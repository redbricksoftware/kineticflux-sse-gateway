import { ForbiddenException, HttpStatus, ServiceUnavailableException, InternalServerErrorException } from '@nestjs/common';
import type { ArgumentsHost } from '@nestjs/common';
import { KFLogger } from '@kineticflux/logger';
import { GlobalExceptionFilter } from './httpException.filter.js';

/** Typed mock for KFLogger. */
type LoggerMock = {
  [K in keyof KFLogger]: KFLogger[K] extends (...args: unknown[]) => unknown ? jest.Mock : KFLogger[K];
};

function makeLoggerMock(): LoggerMock {
  return {
    log: jest.fn(),
    info: jest.fn(),
    warn: jest.fn(),
    error: jest.fn(),
    debug: jest.fn(),
    verbose: jest.fn(),
    fatal: jest.fn(),
    setLogLevels: jest.fn(),
  } as unknown as LoggerMock;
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
  let logger: LoggerMock;
  let filter: GlobalExceptionFilter;

  beforeEach(() => {
    logger = makeLoggerMock();
    filter = new GlobalExceptionFilter(logger as unknown as KFLogger);
  });

  it('returns 403 JSON for a ForbiddenException and does NOT call logger.error', () => {
    const res = makeResponseMock();
    const host = makeHost(res);

    filter.catch(new ForbiddenException(), host);

    expect(res.status).toHaveBeenCalledWith(HttpStatus.FORBIDDEN);
    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.FORBIDDEN, message: 'Forbidden' });
    expect(logger.error).not.toHaveBeenCalled();
  });

  it('returns 500 with generic message for an unknown Error and calls logger.error exactly once', () => {
    const res = makeResponseMock();
    const host = makeHost(res);
    const boom = new Error('boom');

    filter.catch(boom, host);

    expect(res.status).toHaveBeenCalledWith(HttpStatus.INTERNAL_SERVER_ERROR);
    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.INTERNAL_SERVER_ERROR, message: 'Internal Server Error' });
    expect(logger.error).toHaveBeenCalledTimes(1);
    expect(logger.error).toHaveBeenCalledWith('Unhandled error', { err: boom });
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
    expect(logger.error).not.toHaveBeenCalled();
    expect(logger.warn).toHaveBeenCalledTimes(1);
  });

  it('logs a 500 InternalServerErrorException HttpException at WARN and passes its message through (SSE-XUX-001)', () => {
    const res = makeResponseMock();
    const host = makeHost(res);

    filter.catch(new InternalServerErrorException('explicit downstream failure'), host);

    expect(res.status).toHaveBeenCalledWith(HttpStatus.INTERNAL_SERVER_ERROR);
    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.INTERNAL_SERVER_ERROR, message: 'explicit downstream failure' });
    // A deliberate HttpException is not an unhandled crash — WARN, never ERROR.
    expect(logger.error).not.toHaveBeenCalled();
    expect(logger.warn).toHaveBeenCalledTimes(1);
  });

  it('still logs a raw non-HttpException 5xx at ERROR with the generic body (SSE-XUX-001 regression guard)', () => {
    const res = makeResponseMock();
    const host = makeHost(res);
    const boom = new Error('kaboom');

    filter.catch(boom, host);

    expect(res.json).toHaveBeenCalledWith({ statusCode: HttpStatus.INTERNAL_SERVER_ERROR, message: 'Internal Server Error' });
    expect(logger.error).toHaveBeenCalledTimes(1);
    expect(logger.warn).not.toHaveBeenCalled();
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
