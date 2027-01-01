import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { loadEnvFile } from './loadEnvFile.js';

describe('loadEnvFile', () => {
  const dir = mkdtempSync(join(tmpdir(), 'gateway-env-'));
  const file = join(dir, '.env');
  const names = ['GATEWAY_TEST_FROM_FILE', 'GATEWAY_TEST_SET'];

  afterEach(() => {
    for (const name of names) delete process.env[name];
  });
  afterAll(() => rmSync(dir, { recursive: true }));

  it('sets what the file names, and keeps what is set already', () => {
    writeFileSync(file, 'GATEWAY_TEST_FROM_FILE=file\nGATEWAY_TEST_SET=file\n');
    process.env.GATEWAY_TEST_SET = 'environment';
    loadEnvFile(file);
    expect(names.map((name) => process.env[name])).toEqual(['file', 'environment']);
  });

  it('does nothing without a file', () => {
    expect(() => loadEnvFile(join(dir, 'missing'))).not.toThrow();
  });

  it('comes before the app module in main.ts', () => {
    const main = readFileSync(new URL('./main.ts', import.meta.url), 'utf8');
    const at = main.indexOf("import './loadEnvFile.js'");
    expect(at).toBeGreaterThan(-1);
    expect(at).toBeLessThan(main.indexOf("from './app.module.js'"));
  });
});
