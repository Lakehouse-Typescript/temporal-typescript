/**
 * Reading the Worker Deployment version a message or a stored string names.
 *
 * A version string is `<deployment name>.<build ID>` (the deprecated form) or `<deployment name>:<build ID>` (the form
 * search attributes store). A deployment name can contain neither separator while a build ID can contain both, so the
 * first separator always ends the name: `orders.1.2.3` is build ID `1.2.3` of deployment `orders`.
 */

export interface WorkerDeploymentTarget {
  deploymentName: string;
  buildId: string;
}

/** Split a version string, or return undefined when it lacks a deployment name, a separator or a build ID. */
export function splitWorkerDeploymentVersion(version: string): WorkerDeploymentTarget | undefined {
  const separator = version.search(/[.:]/);
  return separator > 0 && separator < version.length - 1
    ? { deploymentName: version.slice(0, separator), buildId: version.slice(separator + 1) }
    : undefined;
}

/**
 * The version `value` names: a version message, or a version string. The hint supplies the deployment name when the
 * value has only a build ID; a legacy series name may itself contain a separator, so a string that starts with the
 * hint is split there.
 */
export function workerDeploymentTargetFromValue(
  value: unknown,
  deploymentNameHint = '',
): WorkerDeploymentTarget | undefined {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    const version: { deploymentName?: unknown; name?: unknown; buildId?: unknown } = value;
    const deploymentName = String(version.deploymentName ?? version.name ?? deploymentNameHint);
    const buildId = String(version.buildId ?? '');
    return deploymentName && buildId ? { deploymentName, buildId } : undefined;
  }
  const version = String(value ?? '');
  if (!version) return undefined;
  if (deploymentNameHint && (version.startsWith(`${deploymentNameHint}.`) || version.startsWith(`${deploymentNameHint}:`))) {
    const buildId = version.slice(deploymentNameHint.length + 1);
    return buildId ? { deploymentName: deploymentNameHint, buildId } : undefined;
  }
  return splitWorkerDeploymentVersion(version) ??
    (deploymentNameHint ? { deploymentName: deploymentNameHint, buildId: version } : undefined);
}
