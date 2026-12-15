export interface TimestarErrorOptions {
  cause?: unknown;
  retryable?: boolean;
}

export class TimestarError extends Error {
  public readonly retryable: boolean;

  constructor(
    message: string,
    public readonly statusCode: number,
    public readonly code?: string,
    options?: TimestarErrorOptions,
  ) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "TimestarError";
    this.retryable = options?.retryable ?? false;
  }
}
