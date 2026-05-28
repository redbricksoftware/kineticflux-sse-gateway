import { ArgumentsHost, Catch, ExceptionFilter, HttpException, HttpStatus } from '@nestjs/common';
import type { Response } from 'express';

@Catch()
export class GlobalExceptionFilter implements ExceptionFilter {
  catch(exception: unknown, host: ArgumentsHost): void {
    const res = host.switchToHttp().getResponse<Response>();
    const status =
      exception instanceof HttpException ? exception.getStatus() : HttpStatus.INTERNAL_SERVER_ERROR;
    // In prod, never echo internal exception text. For 4xx HttpExceptions the
    // status is meaningful; the body stays generic.
    const message =
      status >= 500 ? 'Internal Server Error' : (exception as HttpException).message ?? 'Error';
    if (!res.headersSent) {
      res.status(status).json({ statusCode: status, message });
    }
  }
}
