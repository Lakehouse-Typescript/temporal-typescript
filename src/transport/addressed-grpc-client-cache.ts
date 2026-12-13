/** A small reusable cache for gRPC clients whose addresses can change with cluster membership. */
export const maximumAddressedGrpcClients = 256;

export interface ClosableGrpcClient {
  close(): void;
}

export interface AddressedGrpcClientLease<ClientType> {
  client: ClientType;
  release(): void;
}

/** Keeps recently used clients while ensuring active RPCs keep their client until they finish. */
export function acquireAddressedGrpcClient<ClientType extends ClosableGrpcClient>(
  clients: Map<string, ClientType>,
  activeCalls: Map<ClientType, number>,
  address: string,
  create: () => ClientType,
): AddressedGrpcClientLease<ClientType> {
  let client = clients.get(address);
  if (client) {
    clients.delete(address);
    clients.set(address, client);
  } else {
    trimAddressedGrpcClients(clients, activeCalls, maximumAddressedGrpcClients - 1);
    client = create();
    clients.set(address, client);
  }
  const leasedClient = client;
  activeCalls.set(leasedClient, (activeCalls.get(leasedClient) ?? 0) + 1);

  let released = false;
  return {
    client: leasedClient,
    release: () => {
      if (released) return;
      released = true;
      const active = activeCalls.get(leasedClient) ?? 1;
      if (active <= 1) activeCalls.delete(leasedClient);
      else activeCalls.set(leasedClient, active - 1);
      if (clients.get(address) === leasedClient) {
        clients.delete(address);
        clients.set(address, leasedClient);
      }
      trimAddressedGrpcClients(clients, activeCalls, maximumAddressedGrpcClients);
    },
  };
}

/** Evicts least recently used idle clients; active clients may temporarily take the cache over its limit. */
export function trimAddressedGrpcClients<ClientType extends ClosableGrpcClient>(
  clients: Map<string, ClientType>,
  activeCalls: ReadonlyMap<ClientType, number>,
  maximumEntries: number,
): void {
  let excess = clients.size - maximumEntries;
  if (excess <= 0) return;
  for (const [address, client] of clients) {
    if (excess <= 0) break;
    if ((activeCalls.get(client) ?? 0) > 0) continue;
    clients.delete(address);
    client.close();
    excess--;
  }
}

export function closeAddressedGrpcClients<ClientType extends ClosableGrpcClient>(
  clients: Map<string, ClientType>,
  activeCalls: Map<ClientType, number>,
): void {
  for (const client of clients.values()) client.close();
  clients.clear();
  activeCalls.clear();
}
