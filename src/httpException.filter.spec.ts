import { ForbiddenException, HttpStatus } from '@nestjs/common';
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

  it('does not write to a response that has already sent headers', () => {
    const res = makeResponseMock();
    res.headersSent = true;
    const host = makeHost(res);

    filter.catch(new Error('late'), host);

    expect(res.status).not.toHaveBeenCalled();
    expect(res.json).not.toHaveBeenCalled();
  });
});
