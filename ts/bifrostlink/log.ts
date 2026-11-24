export type Logger = {
	warn(...data: unknown[]): void;
	debug(...data: unknown[]): void;
};

export const log: Logger = {
	warn: (...data) => console.warn('bifrostlink:', ...data),
	debug: () => {},
};

export function setLogger(logger: Partial<Logger>): void {
	Object.assign(log, logger);
}
