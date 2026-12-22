/** Releases resources acquired before the full shutdown coordinator is available. */
export type RegisterStartupCleanup = (cleanup: () => unknown) => void;

export class StartupResources {
  private readonly cleanups: Array<() => unknown> = [];

  readonly add: RegisterStartupCleanup = cleanup => {
    this.cleanups.push(cleanup);
  };

  release(): void {
    this.cleanups.length = 0;
  }

  async close(): Promise<void> {
    for (const cleanup of this.cleanups.splice(0).reverse()) {
      try {
        await cleanup();
      } catch (error) {
        console.error('Startup cleanup failed', error);
      }
    }
  }
}
