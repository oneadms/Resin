export type StatusCodeParseError =
  | { key: "状态码必须是整数" }
  | { key: "状态码必须在 {{min}} 到 {{max}} 之间"; min: number; max: number }
  | { key: "最多填写 {{count}} 个状态码"; count: number };

export type ParsedStatusCodes =
  | { ok: true; codes: number[] }
  | { ok: false; error: StatusCodeParseError };

const MAX_STATUS_CODES = 32;
const MIN_STATUS_CODE = 100;
const MAX_STATUS_CODE = 599;

// Parses "403\n429" or "403, 429" into a deduplicated, sorted list of codes.
// Invalid input yields ok=false so the form can block submission instead of
// silently dropping a code the operator typed.
export function parseStatusCodes(input: string | undefined): ParsedStatusCodes {
  if (!input || input.trim() === "") {
    return { ok: true, codes: [] };
  }

  const codes: number[] = [];
  for (const rawToken of input.split(/[\n,]+/)) {
    const token = rawToken.trim();
    if (token === "") {
      continue;
    }
    if (!/^\d+$/.test(token)) {
      return { ok: false, error: { key: "状态码必须是整数" } };
    }
    const code = Number(token);
    if (code < MIN_STATUS_CODE || code > MAX_STATUS_CODE) {
      return {
        ok: false,
        error: { key: "状态码必须在 {{min}} 到 {{max}} 之间", min: MIN_STATUS_CODE, max: MAX_STATUS_CODE },
      };
    }
    if (!codes.includes(code)) {
      codes.push(code);
    }
    if (codes.length > MAX_STATUS_CODES) {
      return { ok: false, error: { key: "最多填写 {{count}} 个状态码", count: MAX_STATUS_CODES } };
    }
  }

  codes.sort((a, b) => a - b);
  return { ok: true, codes };
}

// Renders a parse error to the Chinese message key used by this project's i18n
// (components call t(message)), interpolating numeric values first.
export function statusCodeParseErrorMessage(error: StatusCodeParseError): string {
  switch (error.key) {
    case "状态码必须在 {{min}} 到 {{max}} 之间":
      return `状态码必须在 ${error.min} 到 ${error.max} 之间`;
    case "最多填写 {{count}} 个状态码":
      return `最多填写 ${error.count} 个状态码`;
    default:
      return error.key;
  }
}
