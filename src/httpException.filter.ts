import { ArgumentsHost, Catch, ExceptionFilter, HttpException, HttpStatus, Injectable } from '@nestjs/common';
import type { Response } from 'express';
import { KFLogger } from '@kineticflux/logger';

@Injectable()
@Catch()
export class GlobalExceptionFilter implements ExceptionFilter {
  constructor(private readonly logger: KFLogger) {}

  catch(exception: unknown, host: ArgumentsHost): void {
    const res = host.switchToHttp().getResponse<Response>();
    const isHttpException = exception instanceof HttpException;
    const status = isHttpException ? exception.getStatus() : HttpStatus.INTERNAL_SERVER_ERROR;

    // SSE-XUX-001: distinguish a DELIBERATE HttpException from a truly unhandled
    // error. A 5xx HttpException — e.g. HealthController.ready throwing
    // ServiceUnavailableException('redis unavailable') on every kubelet probe
    // during a Redis outage — is expected, not a crash: log it at WARN (not
    // ERROR 'Unhandled error') so it doesn't drown the logs / trigger alert
    // fatigue exactly when a real crash-class bug would matter. Only a
    // non-HttpException 5xx is logged as an unhandled error.
    if (status >= 500) {
      if (isHttpException) {
        this.logger.warn('Handled 5xx HttpException', { status, message: exception.message });
      } else {
        this.logger.error('Unhandled error', { err: exception });
      }
    }

    // Nest-authored HttpException messages are deliberate and safe to surface
    // (they preserve the intentional diagnostic, e.g. 'redis unavailable' on
    // /ready). A raw non-HttpException 5xx uses the generic message so internal
    // details never leak.
    const message = isHttpException ? exception.message : 'Internal Server Error';
    if (!res.headersSent) res.status(status).json({ statusCode: status, message });
  }
}
