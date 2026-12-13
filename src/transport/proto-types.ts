import type { google } from '@temporalio/proto';

/** The `Long` class protobufjs uses for decoded int64 fields. */
export type Long = NonNullable<google.protobuf.ITimestamp['seconds']>;

/**
 * An int64 as protobufjs decodes it (`Long`), as JSON carries it (a decimal string), or as in-process
 * callers pass it (a number). protobufjs encodes all three.
 */
export type Int64Like = Long | number | string;

/**
 * A protobuf message as the server reads and writes it. The generated interfaces type every int64 field as
 * `Long`, but requests built in process and the values this code writes back carry plain numbers, which
 * protobufjs encodes the same way; every other field keeps its generated type.
 */
export type ProtoMessage<T> = T extends Long ? Int64Like
  : T extends Uint8Array ? T
  : T extends ReadonlyArray<infer Element> ? Array<ProtoMessage<Element>>
  : T extends object ? { -readonly [Key in keyof T]: ProtoMessage<T[Key]> }
  : T;

/**
 * A request this code builds for another component. Its top-level fields may be explicitly `undefined`,
 * which protobufjs and the in-process handlers treat as unset.
 */
export type OutgoingRequest<T> = { [Key in keyof T]?: T[Key] | undefined };
