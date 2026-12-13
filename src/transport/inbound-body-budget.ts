import type { IncomingMessage } from 'node:http';

export interface InboundBodyBudgetLease {
  /** Reserves bytes for this request, returning false when other requests hold the remaining budget. */
  tryReserve(bytes: number): boolean;
  release(): void;
}

/** Limits the combined request-body bytes retained by inbound HTTP handlers in this process. */
export class InboundBodyBudget {
  private reservedBytes = 0;

  constructor(private readonly limitBytes: number) {
    if (!Number.isSafeInteger(limitBytes) || limitBytes < 1) {
      throw new Error('Inbound body budget must be a positive safe integer');
    }
  }

  createLease(): InboundBodyBudgetLease {
    let requestBytes = 0;
    let released = false;
    return {
      tryReserve: (bytes: number): boolean => {
        if (!Number.isSafeInteger(bytes) || bytes < 0) {
          throw new Error('Inbound body reservation must be a non-negative safe integer');
        }
        if (released) return false;
        if (bytes === 0) return true;
        const otherRequestBytes = this.reservedBytes - requestBytes;
        if (otherRequestBytes > 0 && this.reservedBytes + bytes > this.limitBytes) return false;
        this.reservedBytes += bytes;
        requestBytes += bytes;
        return true;
      },
      release: (): void => {
        if (released) return;
        released = true;
        this.reservedBytes -= requestBytes;
        requestBytes = 0;
      },
    };
  }
}

/** Reserves a declared length up front; streaming bodies reserve each chunk as it arrives. */
export function inboundBodyReservationBytes(request: IncomingMessage): number {
  const contentLengthHeader = request.headers['content-length'];
  if (typeof contentLengthHeader === 'string') {
    const contentLength = Number(contentLengthHeader);
    if (Number.isSafeInteger(contentLength) && contentLength >= 0) return contentLength;
  }
  return 0;
}
