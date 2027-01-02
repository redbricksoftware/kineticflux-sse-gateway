/**
 * `INTERNAL_HTTP_HOSTS`: the services of a private container network that may be called over plain
 * http, separated by commas. The same setting and rule as in svc: names without a dot only, as
 * containers have, so no address of another network and no public name can get in by mistake.
 */
const CONTAINER_NAME = /^[a-z0-9]([a-z0-9_-]*[a-z0-9])?$/;

export function internalHttpHosts(raw: string | undefined = process.env.INTERNAL_HTTP_HOSTS): ReadonlySet<string> {
  const names = (raw ?? '')
    .split(',')
    .map((name) => name.trim().toLowerCase())
    .filter(Boolean);
  for (const name of names) {
    // `2130706433` is a way to write an IP address.
    if (!CONTAINER_NAME.test(name) || /^(0x[0-9a-f]*|\d+)$/.test(name) || name === 'localhost') {
      throw new Error(`INTERNAL_HTTP_HOSTS takes names of containers, such as svc, and "${name}" is none. Use https:// for everything else.`);
    }
  }
  return new Set(names);
}
