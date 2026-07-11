import { ForbiddenException, HttpStatus, ServiceUnavailableException, InternalServerErrorException } from '@nestjs/common';
import type { ArgumentsHost } from '@nestjs/common';
import type { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { GlobalExceptionFilter } from './httpException.filter.js';

/** Recorded calls at a given level (KFLoggerMock records instead of jest.fn stubs). */
function callsAt(logger: KFLoggerMock, level: string) {
  return logger.calls.filter((c) => c.level === level);
}

interface MockResponse {
  headersSent: boolean;
  status: jest.Mock;
  json: jest.Mock;
}

function makeResponseMock(): MockResponse {
  const mock: MockResponse = {
    headersSent: false,
    status: jest.fn(),
    json: jest.fn(),
  };
  // chain: res.status(n).json(body)
  mock.status.mockReturnValue(mock);
  return mock;
}

function makeHost(res: MockResponse): ArgumentsHost {
  return {
    switchToHttp: () => ({
      getResponse: <T>() => res as unknown as T,
      getRequest: () => ({}),
    }),
  } as unknown as ArgumentsHost;
}

describe('GlobalExceptionFilter', () => {
  let logger: KFLoggerMock;
  let filter: GlobalExceptionFilter;

  beforeEach(() => {
    logger = new KFLoggerMock();
    filter = new GlobalExceptionFilter(logger as unknown as KFLogger);
  });

  it('returns 403 JSON for a ForbiddenException and does NOT call logger.error', () => {
    const res = makeResponseMock();
    const host = makeHost(res);

    filter.catch(new ForbiddenException(), host);

    expect(res.status).toHaveBeenCalledWith(HttpStatus.FORBIDDEN);
    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.FORBIDDEN, message: 'Forbidden' });
    expect(callsAt(logger, 'error')).toHaveLength(0);
  });

  it('returns 500 with generic message for an unknown Error and calls logger.error exactly once', () => {
    const res = makeResponseMock();
    const host = makeHost(res);
    const boom = new Error('boom');

    filter.catch(boom, host);

    expect(res.status).toHaveBeenCalledWith(HttpStatus.INTERNAL_SERVER_ERROR);
    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.INTERNAL_SERVER_ERROR, message: 'Internal Server Error' });
    expect(callsAt(logger, 'error')).toHaveLength(1);
    expect(callsAt(logger, 'error')[0]).toMatchObject({ message: 'Unhandled error', meta: { err: boom } });
  });

  // SSE-XUX-001: a deliberate 5xx HttpException (e.g. /ready 503 'redis
  // unavailable') must keep its diagnostic message and be logged at WARN, not
  // logged as ERROR 'Unhandled error' with a rewritten body.
  it('passes through a 503 ServiceUnavailableException message and logs it at WARN, not ERROR (SSE-XUX-001)', () => {
    const res = makeResponseMock();
    const host = makeHost(res);

    filter.catch(new ServiceUnavailableException('redis unavailable'), host);

    expect(res.status).toHaveBeenCalledWith(HttpStatus.SERVICE_UNAVAILABLE);
    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.SERVICE_UNAVAILABLE, message: 'redis unavailable' });
    expect(callsAt(logger, 'error')).toHaveLength(0);
    expect(callsAt(logger, 'warn')).toHaveLength(1);
  });

  it('logs a 500 InternalServerErrorException HttpException at WARN and passes its message through (SSE-XUX-001)', () => {
    const res = makeResponseMock();
    const host = makeHost(res);

    filter.catch(new InternalServerErrorException('explicit downstream failure'), host);

    expect(res.status).toHaveBeenCalledWith(HttpStatus.INTERNAL_SERVER_ERROR);
    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.INTERNAL_SERVER_ERROR, message: 'explicit downstream failure' });
    // A deliberate HttpException is not an unhandled crash — WARN, never ERROR.
    expect(callsAt(logger, 'error')).toHaveLength(0);
    expect(callsAt(logger, 'warn')).toHaveLength(1);
  });

  it('still logs a raw non-HttpException 5xx at ERROR with the generic body (SSE-XUX-001 regression guard)', () => {
    const res = makeResponseMock();
    const host = makeHost(res);
    const boom = new Error('kaboom');

    filter.catch(boom, host);

    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.INTERNAL_SERVER_ERROR, message: 'Internal Server Error' });
    expect(callsAt(logger, 'error')).toHaveLength(1);
    expect(callsAt(logger, 'warn')).toHaveLength(0);
  });

  it('does not write to a response that has already sent headers', () => {
    const res = makeResponseMock();
    res.headersSent = true;
    const host = makeHost(res);

    filter.catch(new Error('late'), host);

    expect(res.status).not.toHaveBeenCalled();
    expect(res.json).not.toHaveBeenCalled();
  });
});
