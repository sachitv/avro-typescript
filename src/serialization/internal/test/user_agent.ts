/** What Node has as its user agent. */
export const NODE = "Node.js/24";

/**
 * Replaces the user agent of the runtime, until the result is disposed of.
 */
export function stubUserAgent(userAgent: string | undefined): Disposable {
  Object.defineProperty(navigator, "userAgent", {
    value: userAgent,
    configurable: true,
  });
  return {
    [Symbol.dispose]: () => {
      delete (navigator as { userAgent?: string }).userAgent;
    },
  };
}
