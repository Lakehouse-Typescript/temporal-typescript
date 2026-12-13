import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import { RpcError } from '../../transport/grpc.js';

/** RESOURCE_EXHAUSTED error carrying the namespace-scoped ResourceExhaustedFailure detail. */
export function batchOperationResourceExhausted(
  message: string,
  cause = temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED,
): RpcError {
  const typeName = 'temporal.api.errordetails.v1.ResourceExhaustedFailure';
  const detail = temporal.api.errordetails.v1.ResourceExhaustedFailure.encode({
    cause,
    scope: temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
  }).finish();
  return new RpcError(status.RESOURCE_EXHAUSTED, message, [{
    typeUrl: `type.googleapis.com/${typeName}`,
    value: detail,
  }]);
}
