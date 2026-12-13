import { fingerprint32 } from 'farmhashjs';

export function fullyQualifiedName(library: string, name: string): string {
  return `${library}.${name}`;
}

export function generateChasmTypeId(fqn: string): number {
  return fingerprint32(fqn) >>> 0;
}

export const workflowArchetypeId = generateChasmTypeId(fullyQualifiedName('workflow', 'workflow'));
export const activityArchetypeId = generateChasmTypeId(fullyQualifiedName('activity', 'activity'));
export const nexusOperationArchetypeId = generateChasmTypeId(fullyQualifiedName('nexusoperation', 'operation'));

export const syntheticWorkflowTypes = {
  standaloneActivity: '__temporal_standalone_activity__',
  internalNexusHttp: '__temporal_nexus_http__',
  standaloneNexusOperation: '__temporal_standalone_nexus_operation__',
} as const;

export function temporalNamespaceDivisionSql(workflowTypeColumn: string): string {
  return `CAST(CASE ${workflowTypeColumn}
    WHEN '${syntheticWorkflowTypes.standaloneActivity}' THEN ${activityArchetypeId}
    WHEN '${syntheticWorkflowTypes.internalNexusHttp}' THEN ${nexusOperationArchetypeId}
    WHEN '${syntheticWorkflowTypes.standaloneNexusOperation}' THEN ${nexusOperationArchetypeId}
    ELSE ${workflowArchetypeId} END AS TEXT)`;
}
