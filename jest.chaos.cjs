// RES-X-7 chaos smoke tier — SEPARATE from the default `npm test` unit run.
//
// These specs start real Docker containers (testcontainers) and take real
// dependencies down and back up, so they are minutes-scale and Docker-dependent;
// folding them into the unit config would make every dev-loop run require a
// Docker daemon. Invoke explicitly: `npm run test:chaos`.
//
// Native ESM, same as jest.config.cjs — requires NODE_OPTIONS=--experimental-vm-modules
// (set in the npm script). Without it jest 30 + ts-jest default-esm throws
// "Cannot use import statement outside a module".
module.exports = {
  preset: 'ts-jest/presets/default-esm',
  testEnvironment: 'node',
  extensionsToTreatAsEsm: ['.ts'],
  moduleFileExtensions: ['js', 'json', 'ts'],
  // rootDir is the repo root (NOT src/, as the unit config uses) so the specs
  // under test/chaos/ can import both ../../src/** and their own support/**.
  rootDir: '.',
  testRegex: 'test/chaos/.*\\.chaos-spec\\.ts$',
  moduleNameMapper: { '^(\\.{1,2}/.*)\\.js$': '$1' },
  transform: {
    '^.+\\.tsx?$': ['ts-jest', { useESM: true, tsconfig: '<rootDir>/tsconfig.test.json' }],
  },
  // chaosEnv.ts must run before any spec module is evaluated — app.module.ts
  // captures JWT_ACCESS_SECRET at module-eval time. See its header.
  setupFiles: ['reflect-metadata', '<rootDir>/test/chaos/support/chaosEnv.ts'],
  setupFilesAfterEnv: ['<rootDir>/test-support/jest-esm-globals.ts'],
  // Serial by design: each spec owns a container and mutates process.env
  // (STREAM_REDIS_URL, SVC_INTERNAL_URL) for the whole worker, and parallel
  // outage injection on one Docker daemon is not a fault the service would ever
  // see in production.
  maxWorkers: 1,
  // Container pull + boot + a full outage/recovery cycle. Individual waits are
  // separately deadline-bound so a regression fails with a readable message
  // long before this ceiling.
  testTimeout: 240_000,
  // Same rationale as jest.config.cjs: jest 30 + --experimental-vm-modules on
  // Node 25 keeps the process alive past the post-run grace period on VM module
  // sandbox teardown. Also guarantees the worker exits even if a chaos scenario
  // left a socket half-open, so a failed run can never wedge CI.
  forceExit: true,
};
