/**
 * POST /internal/replication/v1/snapshot: receives a signed replication snapshot from a peer cluster and applies
 * it through History. Signed headers are verified before the body is read, and the body digest before it is parsed.
 */
import { status } from '@grpc/grpc-js';
import { replicationRequestTimeoutMs } from '../config/runtime-settings.js';
import type { TemporalHistoryClient } from '../history/history-client.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import type { HttpPeerPolicy } from '../transport/http-gateway.js';
import { classifyHttpPeer } from '../transport/http-gateway.js';
import { closeHttpRequestAfterResponse } from '../transport/http-request-lifecycle.js';
import { InboundBodyBudget, type InboundBodyBudgetLease } from '../transport/inbound-body-budget.js';
import { ReplicationBodyVerifier, type ReplicationRequestVerifier } from '../transport/replication-auth.js';
import { rejectWithoutReadingBody, rpcCode, type HttpRequest, type HttpResponse } from './http-responses.js';
import { parseReplicationEnvelope, segmentedJsonSource } from './replication-envelope.js';

export interface ReplicationIngressDependencies {
  replicationVerifier: ReplicationRequestVerifier | undefined;
  callbackPeerPolicy: HttpPeerPolicy;
  requestBodyBudget?: InboundBodyBudget;
  /** Applies the snapshot through the History service when this process has no History store (API role). */
  historyClient: TemporalHistoryClient | undefined;
  asyncStore: NativeAsyncEventStore | undefined;
}

export function createReplicationRequestHandler(
  deps: ReplicationIngressDependencies,
): (request: HttpRequest, response: HttpResponse) => Promise<void> {
  const { replicationVerifier, callbackPeerPolicy, historyClient, asyncStore } = deps;
  const requestBodyBudget = deps.requestBodyBudget ?? new InboundBodyBudget(512 * 1024 * 1024);
  return async function handleReplicationRequest(request: HttpRequest, response: HttpResponse): Promise<void> {
    if (!replicationVerifier) {
      rejectWithoutReadingBody(request, response, 503, JSON.stringify({ error: 'Workflow replication is not configured' }));
      return;
    }
    const peer = classifyHttpPeer(request, callbackPeerPolicy);
    if (peer.remote && !peer.encrypted) {
      rejectWithoutReadingBody(request, response, 426, JSON.stringify({ error: 'Remote replication requests require HTTPS' }));
      return;
    }
    const release = replicationVerifier.tryAcquire();
    if (!release) {
      rejectWithoutReadingBody(request, response, 503, JSON.stringify({ error: 'Too many concurrent replication requests' }),
        { 'retry-after': '1' });
      return;
    }
    const abortController = new AbortController();
    const abortIfDisconnected = (): void => {
      if (!response.writableEnded) abortController.abort();
    };
    const cleanupDeadline = (): void => {
      clearTimeout(deadlineTimer);
      request.off('aborted', abortIfDisconnected);
      response.off('close', onResponseClose);
      response.off('finish', cleanupDeadline);
    };
    const onResponseClose = (): void => {
      abortIfDisconnected();
      cleanupDeadline();
    };
    const isDisconnected = (): boolean => abortController.signal.aborted || request.aborted ||
      response.destroyed || response.writableEnded;
    const deadlineTimer = setTimeout(() => {
      abortController.abort();
      if (response.destroyed || response.writableEnded) return;
      closeHttpRequestAfterResponse(request, response);
      response.writeHead(408, { 'content-type': 'application/json' })
        .end(JSON.stringify({ error: 'Replication request timed out' }));
    }, replicationRequestTimeoutMs());
    let bodyBudgetLease: InboundBodyBudgetLease | undefined;
    request.once('aborted', abortIfDisconnected);
    response.once('close', onResponseClose);
    response.once('finish', cleanupDeadline);
    if (request.aborted || response.destroyed) abortController.abort();
    try {
      if (isDisconnected()) return;
      // Authenticate the signed headers (timestamp, nonce, sender, length, digest) before buffering the body.
      bodyBudgetLease = requestBodyBudget.createLease();
      const verified = replicationVerifier.verifyHeaders(
        request.headers,
        Date.now(),
        contentLength => bodyBudgetLease!.tryReserve(contentLength),
      );
      if (!verified.ok) {
        bodyBudgetLease.release();
        rejectWithoutReadingBody(request, response, verified.httpStatus, JSON.stringify({ error: verified.message }),
          verified.httpStatus === 503 ? { 'retry-after': '1' } : {});
        return;
      }
      const bodyVerifier = new ReplicationBodyVerifier(verified.contentLength, verified.contentSha256);
      // Reject malformed UTF-8 instead of silently changing the signed JSON text through replacement decoding.
      // Keep a BOM in the decoded text so the JSON parser retains its current BOM rejection behavior.
      const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
      const textChunks: string[] = [];
      const maxTextSegmentLength = 16 * 1024;
      let pendingTextParts: string[] = [];
      let pendingTextLength = 0;
      const flushTextParts = (): void => {
        if (pendingTextLength === 0) return;
        textChunks.push(pendingTextParts.join(''));
        pendingTextParts = [];
        pendingTextLength = 0;
      };
      const appendText = (text: string): void => {
        for (let offset = 0; offset < text.length;) {
          const segmentLength = Math.min(maxTextSegmentLength - pendingTextLength, text.length - offset);
          pendingTextParts.push(text.slice(offset, offset + segmentLength));
          pendingTextLength += segmentLength;
          offset += segmentLength;
          if (pendingTextLength === maxTextSegmentLength) flushTextParts();
        }
      };
      const discardText = (): void => {
        textChunks.length = 0;
        pendingTextParts = [];
        pendingTextLength = 0;
      };
      let validUtf8 = true;
      if (isDisconnected()) return;
      for await (const chunk of request.iterator({ destroyOnReturn: false })) {
        if (isDisconnected()) return;
        const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        if (!bodyVerifier.update(bytes)) {
          discardText();
          rejectWithoutReadingBody(request, response, 400, JSON.stringify({ error: 'Replication body exceeds its signed length' }));
          return;
        }
        if (validUtf8) {
          try {
            const text = decoder.decode(bytes, { stream: true });
            appendText(text);
          } catch {
            validUtf8 = false;
            discardText();
          }
        }
      }
      if (isDisconnected()) return;
      if (validUtf8) {
        try {
          const trailingText = decoder.decode();
          appendText(trailingText);
          flushTextParts();
        } catch {
          validUtf8 = false;
          discardText();
        }
      }
      if (!bodyVerifier.matches()) {
        discardText();
        response.writeHead(401, { 'content-type': 'application/json' })
          .end(JSON.stringify({ error: 'Invalid replication signature' }));
        return;
      }
      if (!validUtf8) {
        rejectWithoutReadingBody(request, response, 400, JSON.stringify({ error: 'Replication body must be valid UTF-8' }));
        return;
      }
      if (isDisconnected()) return;
      try {
        let envelope: ReturnType<typeof parseReplicationEnvelope>;
        try {
          envelope = parseReplicationEnvelope(segmentedJsonSource(textChunks));
        } finally {
          textChunks.length = 0;
        }
        const senderClusterName = typeof envelope.senderClusterName === 'string' ? envelope.senderClusterName : '';
        const snapshotSequence = envelope.snapshotSequence === undefined ? 0 : Number(envelope.snapshotSequence);
        const snapshotJson = envelope.snapshotJson;
        if (!senderClusterName || snapshotJson === undefined || snapshotJson === 'null' ||
          !Number.isSafeInteger(snapshotSequence) || snapshotSequence < 0) {
          response.writeHead(400, { 'content-type': 'application/json' })
            .end(JSON.stringify({ error: 'Replication message is incomplete' }));
          return;
        }
        if (senderClusterName !== verified.sender) {
          response.writeHead(401, { 'content-type': 'application/json' })
            .end(JSON.stringify({ error: 'Replication sender does not match its signature' }));
          return;
        }
        if (isDisconnected()) return;
        const result = historyClient
          ? await historyClient.applyReplicationSnapshot({
            senderClusterName,
            snapshotJson,
            snapshotSequence,
          }, abortController.signal)
          : await asyncStore!.applyReplicationSnapshot(senderClusterName, JSON.parse(snapshotJson) as unknown, snapshotSequence);
        if (isDisconnected()) return;
        response.writeHead(result === 'deferred' ? 409 : 200, { 'content-type': 'application/json' })
          .end(JSON.stringify({ result }));
      } catch (error) {
        if (isDisconnected()) return;
        console.error('Replication snapshot rejected', error);
        const code = rpcCode(error);
        const httpStatus = code === status.UNAVAILABLE ? 503
          : code === status.DEADLINE_EXCEEDED ? 504
            : code === status.INVALID_ARGUMENT ? 400 : 409;
        response.writeHead(httpStatus, { 'content-type': 'application/json' })
          .end(JSON.stringify({ error: 'Replication snapshot rejected' }));
      }
    } catch (error) {
      if (isDisconnected()) return;
      throw error;
    } finally {
      cleanupDeadline();
      bodyBudgetLease?.release();
      release();
    }
  };
}
