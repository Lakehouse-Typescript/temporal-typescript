import type { temporal as Temporal } from '@temporalio/proto';
import type { ProtoMessage } from '../../transport/proto-types.js';
import { EventType } from '../events.js';

/**
 * Conversion between the Links stored on history events (`temporal.api.common.v1.Link`) and the Links that Nexus
 * requests and responses carry (a URL and a type). A Nexus caller sends its handler a link to the event that scheduled
 * the operation, and records the links its handler returns on the operation's own events, so that each side's history
 * leads to the other's.
 *
 * The format is the one Temporal's server and SDKs share: `temporal:///namespaces/<namespace>/<collection>/<id>/<run ID>`
 * followed by `/history` or `/details`, with the referenced event in the query. The type is the full name of the
 * `temporal.api.common.v1.Link` variant.
 */

/** A Link as this module reads and builds it: event IDs may be plain numbers. */
type Link = ProtoMessage<Temporal.api.common.v1.ILink>;
type NexusLink = Temporal.api.nexus.v1.ILink;

const linkTypePrefix = 'temporal.api.common.v1.Link.';
const eventReferenceType = 'EventReference';
const requestIdReferenceType = 'RequestIdReference';

/** Event types as Temporal's links spell them, such as `NexusOperationScheduled`; both spellings are read. */
const eventTypeNames = new Map<number, string>();
const eventTypesByName = new Map<string, number>();
for (const [name, value] of Object.entries(EventType)) {
  if (typeof value !== 'number') continue;
  const shortName = name.slice('EVENT_TYPE_'.length).toLowerCase().split('_')
    .map(part => part.charAt(0).toUpperCase() + part.slice(1)).join('');
  eventTypeNames.set(value, shortName);
  eventTypesByName.set(shortName, value);
  eventTypesByName.set(name, value);
}

function linkUrl(segments: readonly unknown[], query?: Record<string, string>): string {
  const path = segments.map(segment => encodeURIComponent(String(segment ?? ''))).join('/');
  return `temporal:///namespaces/${path}${query ? `?${new URLSearchParams(query).toString()}` : ''}`;
}

/** The Nexus form of a history event's link, or undefined for a kind that no operation is started or run by. */
function nexusLinkFromLink(link: Link): NexusLink | undefined {
  if (link.workflowEvent) {
    const { namespace, workflowId, runId, eventRef, requestIdRef } = link.workflowEvent;
    const eventId = Number(eventRef?.eventId ?? 0);
    const query = requestIdRef ? {
      eventType: eventTypeNames.get(Number(requestIdRef.eventType ?? 0)) ?? '',
      referenceType: requestIdReferenceType,
      requestID: String(requestIdRef.requestId ?? ''),
    } : {
      ...(eventId > 0 ? { eventID: String(eventId) } : {}),
      eventType: eventTypeNames.get(Number(eventRef?.eventType ?? 0)) ?? '',
      referenceType: eventReferenceType,
    };
    return {
      url: linkUrl([namespace, 'workflows', workflowId, runId, 'history'], query),
      type: `${linkTypePrefix}WorkflowEvent`,
    };
  }
  if (link.workflow) {
    const { namespace, workflowId, runId, reason } = link.workflow;
    return {
      url: linkUrl([namespace, 'workflows', workflowId, runId], reason ? { reason } : undefined),
      type: `${linkTypePrefix}Workflow`,
    };
  }
  if (link.nexusOperation) {
    const { namespace, operationId, runId } = link.nexusOperation;
    return {
      url: linkUrl([namespace, 'nexus-operations', operationId, runId, 'details']),
      type: `${linkTypePrefix}NexusOperation`,
    };
  }
  if (link.activity) {
    const { namespace, activityId, runId } = link.activity;
    return {
      url: linkUrl([namespace, 'activities', activityId, runId, 'details']),
      type: `${linkTypePrefix}Activity`,
    };
  }
  return undefined;
}

export function nexusLinksFromLinks(links: readonly Link[] | null | undefined): NexusLink[] {
  return (links ?? []).flatMap(link => nexusLinkFromLink(link) ?? []);
}

function linkFromNexusLink(link: NexusLink): Link {
  const type = String(link.type ?? '');
  const match = /^temporal:(?:\/\/[^/?#]*)?\/namespaces\/([^/?#]+)\/([^/?#]+)\/([^/?#]+)\/([^/?#]+)(\/[^?#]+)?(?:\?([^#]*))?(?:#.*)?$/i
    .exec(String(link.url ?? ''));
  if (!match) throw new Error('the URL is not a Temporal link');
  const [namespace, id, runId] = [match[1]!, match[3]!, match[4]!].map(segment => decodeURIComponent(segment)) as
    [string, string, string];
  const query = new URLSearchParams(match[6] ?? '');
  switch (`${type} ${match[2]}${match[5] ?? ''}`) {
    case `${linkTypePrefix}WorkflowEvent workflows/history`: {
      const eventType = eventTypesByName.get(query.get('eventType') ?? '');
      if (eventType === undefined) throw new Error('the event type is unknown');
      const event = { namespace, workflowId: id, runId };
      switch (query.get('referenceType')) {
        case eventReferenceType: {
          const eventId = Number(query.get('eventID') ?? 0);
          if (!Number.isSafeInteger(eventId) || eventId < 0) throw new Error('the event ID is invalid');
          return { workflowEvent: { ...event, eventRef: { eventId, eventType } } };
        }
        case requestIdReferenceType:
          return { workflowEvent: { ...event, requestIdRef: { requestId: query.get('requestID') ?? '', eventType } } };
        default:
          throw new Error('the reference type is unknown');
      }
    }
    case `${linkTypePrefix}Workflow workflows`:
      return { workflow: { namespace, workflowId: id, runId, reason: query.get('reason') ?? '' } };
    case `${linkTypePrefix}NexusOperation nexus-operations/details`:
      return { nexusOperation: { namespace, operationId: id, runId } };
    case `${linkTypePrefix}Activity activities/details`:
      return { activity: { namespace, activityId: id, runId } };
    default:
      throw new Error('the URL does not fit the link type, or the type is not supported');
  }
}

/**
 * The links of a handler's answer, as history events store them. A link is no part of the operation's outcome, so, as in
 * Temporal, one that cannot be read is skipped.
 */
export function linksFromNexusLinks(links: readonly NexusLink[] | null | undefined): Link[] {
  return (links ?? []).flatMap(link => {
    try {
      return [linkFromNexusLink(link)];
    } catch (error) {
      console.debug(`Skipped a Nexus link of type ${JSON.stringify(String(link.type ?? '').slice(0, 200))}: ` +
        (error instanceof Error ? error.message : String(error)));
      return [];
    }
  });
}
