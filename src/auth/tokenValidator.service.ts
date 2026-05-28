import { Injectable, UnauthorizedException } from '@nestjs/common';
import axios from 'axios';

export interface ValidatedUser {
  userId: string;
  organizationId: string;
}

@Injectable()
export class TokenValidatorService {
  private readonly svcBaseUrl = process.env.SVC_INTERNAL_URL ?? 'http://localhost:3000';

  async validate(authHeader: string): Promise<ValidatedUser> {
    if (!/^Bearer [A-Za-z0-9\-._~+/]+=*$/.test(authHeader)) {
      throw new UnauthorizedException();
    }
    try {
      const { data } = await axios.get<{ userId: string; organizationId: string }>(
        `${this.svcBaseUrl}/auth/profile`,
        { headers: { Authorization: authHeader }, timeout: 5000 },
      );
      return { userId: data.userId, organizationId: data.organizationId };
    } catch {
      throw new UnauthorizedException();
    }
  }
}
