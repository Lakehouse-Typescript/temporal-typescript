import type {
  ChasmExecutionKey,
  ChasmComponentRef,
  ChasmLifecycleState,
  ChasmNodeKind,
  ChasmNodeRecord,
  ChasmTaskKind,
  ChasmTaskRecord,
} from '../domain.js';
import { fullyQualifiedName, generateChasmTypeId } from './archetypes.js';
import { validateChasmVisibilitySchema } from './visibility.js';

const namePattern = /^[A-Za-z_][A-Za-z0-9_]*$/;
export const CHASM_DELETE_EXECUTION_TASK_TYPE_ID = 0xffff_ffff;

export interface ChasmTransitionContext {
  namespaceId: string;
  businessId: string;
  runId: string;
  archetypeId: number;
  transitionCount: number;
  now: number;
  nodes?: readonly ChasmNodeRecord[];
}

export interface ChasmTerminateComponentRequest {
  identity?: string;
  reason?: string;
  details?: Uint8Array;
  detailsEncoding?: string;
  requestId?: string;
}

export type ChasmNodeMutation =
  | {
      operation: 'upsert-component';
      path: string[];
      component: string | number;
      state: unknown;
      metadata?: Uint8Array;
      metadataEncoding?: string;
    }
  | {
      operation: 'upsert-node';
      path: string[];
      kind: Exclude<ChasmNodeKind, 'component'>;
      typeId: number;
      metadata?: Uint8Array;
      metadataEncoding?: string;
      data?: Uint8Array;
      dataEncoding?: string;
    }
  | { operation: 'delete'; path: string[] };

export interface ChasmScheduledTask {
  type: string;
  data?: Uint8Array;
  dataEncoding?: string;
  destination?: string;
  path?: string[];
  scheduledTime?: number;
}

export interface ChasmComponentResult<State> {
  state: State;
  output?: unknown;
  lifecycleState?: ChasmLifecycleState;
  tasks?: ChasmScheduledTask[];
  nodes?: ChasmNodeMutation[];
}

export interface ChasmComponentVisibility<State = unknown> {
  searchAttributeTypes: Record<string, number>;
  getSearchAttributes(state: State, context: ChasmTransitionContext): Record<string, unknown>;
  getMemo?(state: State, context: ChasmTransitionContext): Uint8Array | undefined;
}

export interface ChasmComponentDefinition<State = unknown, Input = unknown, Event = unknown> {
  name: string;
  initialize(input: Input, context: ChasmTransitionContext): ChasmComponentResult<State>;
  transition(state: State, event: Event, context: ChasmTransitionContext): ChasmComponentResult<State>;
  refreshTasks?(state: State, context: ChasmTransitionContext): ChasmComponentResult<State>;
  terminate?(state: State, request: ChasmTerminateComponentRequest, context: ChasmTransitionContext): ChasmComponentResult<State>;
  visibility?: ChasmComponentVisibility<State>;
  serializeState?(state: State): { data: Uint8Array; encoding: string };
  deserializeState?(data: Uint8Array, encoding: string, key?: ChasmExecutionKey): State;
}

export interface ChasmTaskDefinition {
  name: string;
  kind: ChasmTaskKind;
  validate?(context: ChasmTaskContext): boolean;
  executePure?(context: ChasmTaskContext): ChasmComponentResult<unknown>;
  executeSideEffect?(context: ChasmTaskContext): void | Promise<void>;
}

export interface ChasmTaskContext<State = unknown> {
  key: ChasmExecutionKey;
  componentRef: ChasmComponentRef;
  task: ChasmTaskRecord;
  state: State;
  nodes: readonly ChasmNodeRecord[];
  now: number;
  idempotencyKey: string;
  /**
   * Aborted when the worker loses the task lease (another worker may now run the task). Long-running side
   * effects should pass it to their I/O and stop promptly.
   */
  signal?: AbortSignal;
}

export interface ChasmLibraryDefinition {
  name: string;
  components: ChasmComponentDefinition[];
  tasks?: ChasmTaskDefinition[];
}

export interface RegisteredChasmComponent {
  libraryName: string;
  fullyQualifiedName: string;
  archetypeId: number;
  definition: ChasmComponentDefinition;
}

export interface RegisteredChasmTask {
  libraryName: string;
  fullyQualifiedName: string;
  taskTypeId: number;
  definition: ChasmTaskDefinition;
}

export class ChasmRegistry {
  private readonly libraries = new Set<string>();
  private readonly componentsByName = new Map<string, RegisteredChasmComponent>();
  private readonly componentsById = new Map<number, RegisteredChasmComponent>();
  private readonly tasksByName = new Map<string, RegisteredChasmTask>();
  private readonly tasksById = new Map<number, RegisteredChasmTask>();

  registerLibrary(library: ChasmLibraryDefinition): void {
    this.validateName(library.name, 'library');
    if (this.libraries.has(library.name)) throw new Error(`CHASM library ${library.name} is already registered`);

    const newComponents: RegisteredChasmComponent[] = [];
    const newTasks: RegisteredChasmTask[] = [];
    const componentNames = new Set<string>();
    const taskNames = new Set<string>();
    const componentIds = new Set<number>();
    const taskIds = new Set<number>();

    for (const definition of library.components) {
      this.validateName(definition.name, 'component');
      if (definition.visibility) validateChasmVisibilitySchema(definition.visibility.searchAttributeTypes);
      if (componentNames.has(definition.name)) throw new Error(`CHASM component ${definition.name} is repeated in ${library.name}`);
      componentNames.add(definition.name);
      const fqn = fullyQualifiedName(library.name, definition.name);
      const archetypeId = generateChasmTypeId(fqn);
      if (archetypeId === 0) throw new Error(`CHASM component ${fqn} maps to the reserved archetype ID 0`);
      if (this.componentsByName.has(fqn)) throw new Error(`CHASM component ${fqn} is already registered`);
      const collision = this.componentsById.get(archetypeId);
      if (collision || componentIds.has(archetypeId)) {
        throw new Error(`CHASM component ID ${archetypeId} collides with ${collision?.fullyQualifiedName ?? 'another component in this library'}`);
      }
      componentIds.add(archetypeId);
      newComponents.push({ libraryName: library.name, fullyQualifiedName: fqn, archetypeId, definition });
    }

    for (const definition of library.tasks ?? []) {
      this.validateName(definition.name, 'task');
      if (definition.kind === 'system') {
        throw new Error(`CHASM system task ${definition.name} is reserved for the engine`);
      }
      if (definition.kind === 'pure' && !definition.executePure) {
        throw new Error(`CHASM pure task ${definition.name} must define executePure`);
      }
      if (definition.kind === 'side-effect' && !definition.executeSideEffect) {
        throw new Error(`CHASM side-effect task ${definition.name} must define executeSideEffect`);
      }
      if (definition.kind === 'pure' && definition.executeSideEffect) {
        throw new Error(`CHASM pure task ${definition.name} cannot define executeSideEffect`);
      }
      if (definition.kind === 'side-effect' && definition.executePure) {
        throw new Error(`CHASM side-effect task ${definition.name} cannot define executePure`);
      }
      if (taskNames.has(definition.name)) throw new Error(`CHASM task ${definition.name} is repeated in ${library.name}`);
      taskNames.add(definition.name);
      const fqn = fullyQualifiedName(library.name, definition.name);
      const taskTypeId = generateChasmTypeId(fqn);
      if (taskTypeId === 0) throw new Error(`CHASM task ${fqn} maps to the reserved task ID 0`);
      if (taskTypeId === CHASM_DELETE_EXECUTION_TASK_TYPE_ID) {
        throw new Error(`CHASM task ${fqn} maps to a reserved system task ID`);
      }
      if (this.tasksByName.has(fqn)) throw new Error(`CHASM task ${fqn} is already registered`);
      const collision = this.tasksById.get(taskTypeId);
      if (collision || taskIds.has(taskTypeId)) {
        throw new Error(`CHASM task ID ${taskTypeId} collides with ${collision?.fullyQualifiedName ?? 'another task in this library'}`);
      }
      taskIds.add(taskTypeId);
      newTasks.push({ libraryName: library.name, fullyQualifiedName: fqn, taskTypeId, definition });
    }

    for (const component of newComponents) {
      this.componentsByName.set(component.fullyQualifiedName, component);
      this.componentsById.set(component.archetypeId, component);
    }
    for (const task of newTasks) {
      this.tasksByName.set(task.fullyQualifiedName, task);
      this.tasksById.set(task.taskTypeId, task);
    }
    this.libraries.add(library.name);
  }

  componentById(archetypeId: number): RegisteredChasmComponent | undefined {
    return this.componentsById.get(archetypeId);
  }

  componentArchetypeIds(): number[] {
    return [...this.componentsById.keys()].sort((left, right) => left - right);
  }

  componentByName(name: string): RegisteredChasmComponent | undefined {
    return this.componentsByName.get(name);
  }

  taskById(taskTypeId: number): RegisteredChasmTask | undefined {
    return this.tasksById.get(taskTypeId);
  }

  taskByName(name: string): RegisteredChasmTask | undefined {
    return this.tasksByName.get(name);
  }

  taskTypeIds(): number[] {
    const taskTypeIds = [...this.tasksById.keys()];
    taskTypeIds.push(CHASM_DELETE_EXECUTION_TASK_TYPE_ID);
    return taskTypeIds;
  }

  taskForComponent(component: RegisteredChasmComponent, name: string): RegisteredChasmTask | undefined {
    const fullyQualifiedTaskName = name.includes('.') ? name : fullyQualifiedName(component.libraryName, name);
    return this.tasksByName.get(fullyQualifiedTaskName);
  }

  private validateName(name: string, kind: string): void {
    if (!namePattern.test(name)) throw new Error(`CHASM ${kind} name ${JSON.stringify(name)} is invalid`);
  }
}
