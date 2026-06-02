import { ArgumentsHost, Catch, ExceptionFilter, HttpException, HttpStatus, Injectable } from '@nestjs/common';
import type { Response } from 'express';
import { KFLogger } from '@kineticflux/logger';

@Injectable()
@Catch()
export class GlobalExceptionFilter implements ExceptionFilter {
  constructor(private readonly logger: KFLogger) {}

  catch(exception: unknown, host: ArgumentsHost): void {
    const res = host.switchToHttp().getResponse<Response>();
    const status = exception instanceof HttpException ? exception.getStatus() : HttpStatus.INTERNAL_SERVER_ERROR;
    if (status >= 500) this.logger.error('Unhandled error', { err: exception });
    const message = status >= 500 ? 'Internal Server Error' : exception instanceof HttpException ? exception.message : 'Error';
    if (!res.headersSent) res.status(status).json({ statusCode: status, message });
  }
}
