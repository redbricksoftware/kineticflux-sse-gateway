import { readFileSync } from 'node:fs';
import { parseEnv } from 'node:util';

/**
 * Reads `.env` of the working directory, as the other services do through Nest's
 * ConfigModule. What is set in the real environment wins, and a deployment without the
 * file is fine.
 *
 * main.ts imports this before the app module: JwtModule takes its secret while the
 * modules are imported, so loading the file inside bootstrap() would be too late.
 */
export function loadEnvFile(path = '.env'): void {
  let text: string;
  try {
    text = readFileSync(path, 'utf8');
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') return;
    throw err;
  }
  for (const [name, value] of Object.entries(parseEnv(text))) process.env[name] ??= value;
}

loadEnvFile();
