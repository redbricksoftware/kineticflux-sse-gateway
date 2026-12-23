import net, { type AddressInfo } from 'node:net';
import { Redis } from 'ioredis';
import { buildRedisOptions } from './redisClients.provider.js';

/** Knows subscriptions per connection, and like Redis refuses INFO to a connection that has one. */
class SubscriptionServer {
  readonly channels = new Map<net.Socket, Set<string>>();
  private readonly server = net.createServer((socket) => {
    const mine = new Set<string>();
    this.channels.set(socket, mine);
    socket.on('error', () => undefined).on('close', () => this.channels.delete(socket));
    let rest = '';
    socket.on('data', (data) => {
      rest += data.toString();
      // An array of bulk strings per command; the names and channels of this test have no line breaks.
      for (let m = /^\*(\d+)\r\n/.exec(rest); m; m = /^\*(\d+)\r\n/.exec(rest)) {
        const lines = rest.split('\r\n');
        const size = 1 + 2 * Number(m[1]);
        if (lines.length <= size) return;
        const [name = '', channel = ''] = lines.slice(1, size).filter((_, i) => i % 2 === 1);
        rest = lines.slice(size).join('\r\n');
        socket.write(this.answer(name.toLowerCase(), channel, mine));
      }
    });
  });

  async listen(): Promise<string> {
    await new Promise<void>((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    return `redis://127.0.0.1:${(this.server.address() as AddressInfo).port}`;
  }
  drop(): void {
    this.channels.forEach((_, socket) => socket.destroy());
  }
  async close(): Promise<void> {
    this.drop();
    await new Promise((resolve) => this.server.close(resolve));
  }

  private answer(name: string, channel: string, mine: Set<string>): string {
    if (name === 'subscribe') {
      mine.add(channel);
      return `*3\r\n$9\r\nsubscribe\r\n$${channel.length}\r\n${channel}\r\n:${mine.size}\r\n`;
    }
    if (name === 'hello') return "-ERR unknown command 'HELLO'\r\n";
    if (name === 'info') return mine.size ? "-ERR Can't execute 'info' in subscriber mode\r\n" : '$9\r\nloading:0\r\n';
    return '+OK\r\n';
  }
}

/**
 * ioredis 5 sent such a SUBSCRIBE before its own INFO, which Redis then refused: it
 * connected again without the channel, whose caller had been told that all was well. ioredis 6
 * keeps it until the connection is ready. This holds the dependency to that (sse-gateway-920-01).
 */
it('a channel that is subscribed while the connection comes back stays subscribed, and so do the others', async () => {
  const server = new SubscriptionServer();
  const client = new Redis(await server.listen(), { ...buildRedisOptions('subscriber'), retryStrategy: () => 10 });
  client.on('error', () => undefined);
  await new Promise((resolve) => client.once('ready', resolve));
  await client.subscribe('before');

  const during = new Promise<unknown>((resolve) => client.once('connect', () => resolve(client.subscribe('during'))));
  server.drop();
  await during;
  await new Promise((resolve) => setTimeout(resolve, 200));

  expect([...server.channels.values()].map((c) => [...c].sort())).toEqual([['before', 'during']]);
  client.disconnect();
  await server.close();
});
