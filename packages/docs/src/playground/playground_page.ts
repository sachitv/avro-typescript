/* The page with the large editor. */
import "./example.ts";
import type { Example } from "./example.ts";

const PREFIX = "#code=";

const element = document.querySelector<Example>("avro-example")!;
const choice = document.querySelector<HTMLSelectElement>("#choice")!;
const share = document.querySelector<HTMLButtonElement>("#share")!;
const examples: { name: string; code: string; output: string }[] = JSON.parse(
  document.querySelector("#examples")!.textContent!,
);

/** The code in the address, if someone shared it. */
function readLink(): string | undefined {
  if (!location.hash.startsWith(PREFIX)) {
    return undefined;
  }
  try {
    const text = location.hash.slice(PREFIX.length)
      .replaceAll("-", "+").replaceAll("_", "/");
    const bytes = Uint8Array.from(atob(text), (c) => c.charCodeAt(0));
    return new TextDecoder().decode(bytes);
  } catch {
    return undefined;
  }
}

function makeLink(code: string): string {
  const bytes = new TextEncoder().encode(code);
  const text = btoa(Array.from(bytes, (b) => String.fromCharCode(b)).join(""))
    .replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
  return new URL(PREFIX + text, location.href).href;
}

const shared = readLink();
await customElements.whenDefined("avro-example");
await element.edit();
if (shared !== undefined) {
  // It does not run by itself, as someone else wrote it.
  element.load({ code: shared, output: "" });
}

choice.addEventListener("change", () => {
  element.load(examples.find(({ name }) => name === choice.value)!);
});

share.addEventListener("click", async () => {
  const link = makeLink(element.code);
  history.replaceState(null, "", link);
  try {
    await navigator.clipboard.writeText(link);
    share.textContent = "Copied";
  } catch {
    share.textContent = "The link is in the address bar";
  }
  setTimeout(() => share.textContent = "Copy link to this code", 2_000);
});
