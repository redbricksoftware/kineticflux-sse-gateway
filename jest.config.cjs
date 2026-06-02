// Unit-test config — native ESM via ts-jest (mirrors runner/token-svc).
// Requires NODE_OPTIONS=--experimental-vm-modules (set in package.json scripts);
// jest 30 + ts-jest default-esm throws "Cannot use import statement outside a
// module" without it.
module.exports = {
  preset: 'ts-jest/presets/default-esm',
  testEnvironment: 'node',
  extensionsToTreatAsEsm: ['.ts'],
  moduleFileExtensions: ['js', 'json', 'ts'],
  rootDir: 'src',
  testRegex: '.*\\.spec\\.ts$',
  moduleNameMapper: { '^(\\.{1,2}/.*)\\.js$': '$1' },
  transform: {
    '^.+\\.tsx?$': ['ts-jest', { useESM: true, tsconfig: '<rootDir>/../tsconfig.test.json' }],
  },
  setupFiles: ['reflect-metadata'],
  setupFilesAfterEnv: ['<rootDir>/../test-support/jest-esm-globals.ts'],
  collectCoverageFrom: ['**/*.ts', '!**/*.spec.ts', '!**/*.d.ts'],
  coverageDirectory: '../coverage',
  // Belt-and-suspenders: Jest 30 + --experimental-vm-modules on Node 25 keeps
  // the process alive due to VM module sandbox context cleanup not completing
  // within Jest's 1-second post-run grace period. No real leaked handles are
  // present (--detectOpenHandles reports none). forceExit backstops that
  // infrastructure timing without masking any real resource leaks.
  forceExit: true,
};
