/* The buttons of an example: run it, change it, and go back to how it was. */
import type { Editor } from "./editor.ts";
import { run } from "./run.ts";

export class Example extends HTMLElement {
  #editor?: Editor;
  #running?: AbortController;
  #output = "";

  connectedCallback() {
    if (this.dataset.code === undefined) {
      return;
    }
    this.#output = this.#find(".output").textContent!;
    this.#find(".run").addEventListener("click", () => void this.run());
    this.#find(".edit").addEventListener("click", () => void this.edit());
    this.#find(".reset").addEventListener("click", () => this.reset());
  }

  #find<T extends HTMLElement = HTMLButtonElement>(selector: string): T {
    return this.querySelector<T>(selector)!;
  }

  /** The code as it is now. */
  get code(): string {
    return this.#editor?.getCode() ?? this.dataset.code!;
  }

  #setStatus(text: string, state = "") {
    this.#find(".status").textContent = text;
    this.dataset.state = state;
  }

  /** Runs the code, or stops it if it runs. */
  async run() {
    if (this.#running) {
      this.#running.abort();
      return;
    }
    const running = this.#running = new AbortController();
    const output = this.#find(".output");
    const button = this.#find(".run");
    button.textContent = "Stop";
    this.#setStatus("Running");
    try {
      const { script, mistakes } = await this.#editor?.compile() ??
        { script: this.dataset.script!, mistakes: 0 };
      const lines: string[] = [];
      const { ok, status } = await run(script, this.dataset.base!, (text) => {
        if (this.#running !== running) return;
        lines.push(text);
        output.textContent = lines.join("\n");
      }, running.signal);
      if (this.#running !== running) return;
      output.textContent = lines.join("\n");
      const note = mistakes === 0
        ? ""
        : `, with ${mistakes} type error${mistakes === 1 ? "" : "s"}`;
      this.#setStatus(status + note, ok ? "ok" : "failed");
    } catch (error) {
      if (this.#running === running) {
        this.#setStatus(String(error), "failed");
      }
    } finally {
      if (this.#running === running) {
        this.#running = undefined;
        button.textContent = "Run";
      }
    }
  }

  /** Replaces the code with an editor. */
  async edit() {
    const button = this.#find(".edit");
    button.disabled = true;
    button.textContent = "Loading";
    try {
      const { createEditor } = await import("./editor.ts");
      this.#editor = await createEditor(
        this.#find(".code"),
        this.dataset.code!,
        this.dataset.base!,
        () => void this.run(),
      );
      button.hidden = true;
      this.#find(".reset").hidden = false;
      this.dataset.editing = "";
    } catch (error) {
      button.disabled = false;
      button.textContent = "Edit";
      this.#setStatus(`The editor did not load: ${error}`, "failed");
    }
  }

  /** Goes back to the code of the page. */
  reset() {
    this.#running?.abort();
    this.#running = undefined;
    this.#find(".run").textContent = "Run";
    this.#editor?.setCode(this.dataset.code!);
    this.#find(".output").textContent = this.#output;
    this.#setStatus("Output");
  }

  /** Shows another program in the editor. */
  load(example: { code: string; output: string }) {
    this.dataset.code = example.code;
    this.#output = example.output;
    this.reset();
  }
}

customElements.define("avro-example", Example);
