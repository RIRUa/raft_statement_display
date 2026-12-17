export type ErrorCode =
  | "invalid"
  | "forbidden"
  | "notFound"
  | "alreadyExists"
  /** 一時的に受け付けられない。時間をおけば成功しうる。 */
  | "conflict"
  | "noLeader"
  | "timeout"
  | "unavailable";

/** 利用者に見せてよいメッセージを持つエラー。 */
export class AppError extends Error {
  constructor(
    readonly code: ErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "AppError";
  }
}

export function hasCode(e: unknown, ...codes: ErrorCode[]): boolean {
  return e instanceof AppError && codes.includes(e.code);
}
