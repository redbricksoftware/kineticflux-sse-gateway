import { NON_PRODUCTION_NODE_ENVS, isProductionLike } from '@kineticflux/shared-dto/env/isProductionLike';
import { validateJwtAccessSecret } from './bootValidation.js';

/**
 * DELIBERATE TRIPWIRE — a change-detector, and that is the point. It is not a
 * tautology restating shared-dto's own tests, and it should not be "simplified
 * away" as one.
 *
 * WHY IT LIVES HERE. The gateway consumes `isProductionLike()` in
 * `bootValidation.ts` (validateJwtAccessSecret) and has NO NODE_ENV boot gate of
 * its own. svc does — `assertRecognizedNodeEnv()` refuses to boot on anything
 * outside development/test/staging/production, so a bad allowlist change there
 * still meets a second opinion. The gateway has no such backstop, which makes it
 * the consumer that absorbs a bad set change SILENTLY.
 *
 * WHAT A SILENT CHANGE WOULD COST. Adding any member to shared-dto's allowlist
 * makes that value non-production-like here immediately, which switches OFF the
 * JWT secret-strength bar (the known-bad-default blocklist, including
 * 'dev-access-secret', plus the 32-char minimum). A gateway deployed under the
 * new value would boot green while verifying svc-issued access tokens with a weak
 * or default shared HMAC key — the exact XC-jwt-cors-cookies-F4 hole the bar was
 * added to close.
 *
 * IF THIS SPEC FAILS: do not just update the expected array. Re-evaluate
 * validateJwtAccessSecret's posture for the new value first — decide whether the
 * gateway should really skip the secret bar there — and only then update this
 * deliberately, with that reasoning in the commit message.
 *
 * R5 / shared-dto >=0.0.267.
 */
describe('shared-dto NODE_ENV allowlist (tripwire for the gateway JWT secret bar)', () => {
  it('is exactly {development, test}', () => {
    expect([...NON_PRODUCTION_NODE_ENVS].sort()).toEqual(['development', 'test']);
  });

  /**
   * The export is a frozen ARRAY, not the live lookup Set. That distinction is
   * load-bearing: `Object.freeze` does not protect a Set's contents (they live in
   * internal slots, so `.add()` still succeeds on a frozen Set), so exporting the
   * Set would hand every consumer in the process a live handle on the fail-closed
   * predicate — a way to REMOVE security controls from code, which is precisely
   * what R5 set out to make impossible from the environment.
   */
  it('cannot be relaxed from the consumer side (frozen array, live Set never exported)', () => {
    expect(Array.isArray(NON_PRODUCTION_NODE_ENVS)).toBe(true);
    expect(Object.isFrozen(NON_PRODUCTION_NODE_ENVS)).toBe(true);
    // ESM is always strict, so a write to a frozen array throws rather than
    // failing silently. The cast is what a tampering consumer would have to write.
    expect(() => (NON_PRODUCTION_NODE_ENVS as string[]).push('ci')).toThrow(TypeError);
    expect(NON_PRODUCTION_NODE_ENVS).not.toContain('ci');
    expect(isProductionLike('ci')).toBe(true);
  });

  /**
   * Ties the exported array to the behavior it governs. Without this, the array
   * could drift into a decorative copy — exported and asserted here while the
   * helper matched against some other literal — and the tripwire above would pass
   * while protecting nothing.
   */
  it('governs the real predicate, and through it the gateway secret bar', () => {
    for (const nodeEnv of NON_PRODUCTION_NODE_ENVS) {
      expect(isProductionLike(nodeEnv)).toBe(false);
      // A weak secret is tolerated for every allowlisted value. 'development'
      // reaches this outcome through validateJwtAccessSecret's own earlier
      // (normalized, isDevelopmentEnv) development-env check and 'test' through
      // isProductionLike; both must stay permissive.
      expect(() => validateJwtAccessSecret('short', nodeEnv)).not.toThrow();
    }
  });

  it('enforces the secret bar for a value outside the allowlist', () => {
    expect(isProductionLike('staging')).toBe(true);
    expect(() => validateJwtAccessSecret('short', 'staging')).toThrow(/at least 32 chars/i);
  });
});
