import { UnauthorizedException } from '@nestjs/common';
import axios from 'axios';
import { TokenValidatorService } from './tokenValidator.service';

jest.mock('axios');
const mockedAxios = axios as jest.Mocked<typeof axios>;

describe('TokenValidatorService', () => {
  let service: TokenValidatorService;

  beforeEach(() => {
    service = new TokenValidatorService();
    jest.clearAllMocks();
  });

  it('returns user profile on valid token', async () => {
    mockedAxios.get.mockResolvedValueOnce({
      data: { userId: 'user-1', organizationId: 'org-1' },
    });

    const result = await service.validate('Bearer valid-token');

    expect(result).toEqual({ userId: 'user-1', organizationId: 'org-1' });
    expect(mockedAxios.get).toHaveBeenCalledWith(
      expect.stringContaining('/auth/profile'),
      expect.objectContaining({ headers: { Authorization: 'Bearer valid-token' }, timeout: 5000 }),
    );
  });

  it('throws UnauthorizedException on 401 from svc', async () => {
    const error = Object.assign(new Error('Request failed with status code 401'), { response: { status: 401 } });
    mockedAxios.get.mockRejectedValueOnce(error);

    await expect(service.validate('Bearer bad-token')).rejects.toThrow(UnauthorizedException);
  });

  it('throws UnauthorizedException on network error', async () => {
    mockedAxios.get.mockRejectedValueOnce(new Error('ECONNREFUSED'));

    await expect(service.validate('Bearer some-token')).rejects.toThrow(UnauthorizedException);
  });

  it('rejects a non-Bearer Authorization header before any HTTP call (HIGH-3)', async () => {
    await expect(service.validate('Basic abc')).rejects.toBeInstanceOf(UnauthorizedException);
    await expect(service.validate('Bearer bad\r\ninjected')).rejects.toBeInstanceOf(UnauthorizedException);
    expect(mockedAxios.get).not.toHaveBeenCalled();
  });
});
