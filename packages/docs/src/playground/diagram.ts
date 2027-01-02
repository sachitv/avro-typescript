/*
 * Draws the diagrams of a page, again when the theme changes.
 *
 * Not while building: Mermaid needs a browser to measure text, and
 * beautiful-mermaid, which does not, cuts off the labels of sequence diagrams.
 */

let count = 0;

class Diagram extends HTMLElement {
  #source = "";

  connectedCallback() {
    this.#source = this.querySelector("pre")!.textContent!;
    void this.#draw();
    new MutationObserver(() => void this.#draw()).observe(
      document.documentElement,
      { attributeFilter: ["data-theme"] },
    );
  }

  async #draw() {
    const { default: mermaid } = await import("mermaid");
    // Mermaid measures the text, so the font has to be there.
    await document.fonts.load('16px "IBM Plex Sans Variable"');
    const style = getComputedStyle(document.documentElement);
    const color = (name: string) => style.getPropertyValue(`--avro-${name}`);
    mermaid.initialize({
      startOnLoad: false,
      theme: "base",
      fontFamily: '"IBM Plex Sans Variable", sans-serif',
      themeVariables: {
        fontSize: "15px",
        background: color("paper"),
        primaryColor: color("raised"),
        primaryTextColor: color("ink"),
        primaryBorderColor: color("line-strong"),
        secondaryColor: color("raised"),
        tertiaryColor: color("paper"),
        tertiaryTextColor: color("ink"),
        tertiaryBorderColor: color("line"),
        lineColor: color("accent"),
        textColor: color("ink"),
        edgeLabelBackground: color("paper"),
        noteBkgColor: color("accent-soft"),
        noteTextColor: color("ink"),
        noteBorderColor: color("line-strong"),
        labelBoxBkgColor: color("raised"),
        labelBoxBorderColor: color("line-strong"),
      },
    });
    const { svg } = await mermaid.render(`diagram-${count++}`, this.#source);
    this.innerHTML = svg;
    const image = this.querySelector("svg")!;
    // On a phone it scrolls rather than getting too small to read. Mermaid sets
    // the size of the diagram as the largest width.
    image.style.minWidth = `min(30rem, ${image.style.maxWidth})`;
    image.setAttribute("role", "img");
    image.setAttribute("aria-label", this.dataset.label!);
  }
}

customElements.define("avro-diagram", Diagram);
