/*
 * The editor. It is large, so the other modules only import it when someone
 * wants to change code.
 */
import * as monaco from "monaco-editor/editor";
import "monaco-editor/features/register.all";
import "monaco-editor/languages/definitions/typescript/register";
import {
  getTypeScriptWorker,
  ModuleKind,
  ModuleResolutionKind,
  ScriptTarget,
  typescriptDefaults,
} from "monaco-editor/languages/features/typescript/register";
import { createHighlighterCore } from "@shikijs/core";
import { createJavaScriptRegexEngine } from "@shikijs/engine-javascript";
import { shikiToMonaco } from "@shikijs/monaco";
import EditorWorker from "monaco-editor/editor/editor.worker?worker";
import TypeScriptWorker from "monaco-editor/languages/features/typescript/ts.worker?worker";

const LIBRARY = "file:///library/";

self.MonacoEnvironment = {
  getWorker: (_id, label) =>
    label === "typescript" ? new TypeScriptWorker() : new EditorWorker(),
};

// Without `lib`, which takes names of files here and not "dom": with a wrong one,
// even `console` is an error. The default for ESNext has those of browsers.
typescriptDefaults.setCompilerOptions({
  target: ScriptTarget.ESNext,
  module: ModuleKind.ESNext,
  moduleResolution: ModuleResolutionKind.NodeJs,
  strict: true,
  baseUrl: "file:///",
  paths: {
    "@sachitv/avro-typescript": [`${LIBRARY}mod`],
    "@sachitv/avro-typescript/no-codegen": [`${LIBRARY}mod_no_codegen`],
  },
});

/** The size of the text in the code of the pages. */
const FONT_SIZE = 14;
const LINE_HEIGHT = 24;
const PADDING = 16;

let count = 0;
let types: Promise<void> | undefined;
let highlighter: Promise<void> | undefined;

/** Gives the editor the types of the library of this branch. */
function loadTypes(base: string): Promise<void> {
  return types ??= (async () => {
    const response = await fetch(`${base.replace(/\/?$/, "/")}lib/types.json`);
    if (!response.ok) {
      throw new Error(`The types of the library: ${response.status}`);
    }
    const files: Record<string, string> = await response.json();
    typescriptDefaults.setExtraLibs(
      Object.entries(files).map(([path, content]) => ({
        content,
        filePath: LIBRARY + path,
      })),
    );
  })();
}

const THEMES = { dark: "github-dark", light: "github-light" };

/** Colours the code as in the pages. */
async function loadHighlighter(): Promise<void> {
  const highlighter = await createHighlighterCore({
    engine: createJavaScriptRegexEngine(),
    langs: [import("@shikijs/langs/typescript")],
    themes: await Promise.all([
      import("@shikijs/themes/github-dark"),
      import("@shikijs/themes/github-light"),
    ]).then((themes) =>
      themes.map(({ default: theme }) => ({
        ...theme,
        colors: { ...theme.colors, ...getColors(theme.type!) },
      }))
    ),
  });
  shikiToMonaco(highlighter, monaco);
  setTheme();
  new MutationObserver(setTheme).observe(document.documentElement, {
    attributeFilter: ["data-theme"],
  });
}

/** The colours of the site, as the editor cannot use those of its CSS. */
function getColors(theme: string): Record<string, string> {
  const dark = theme === "dark";
  const raised = dark ? "#1f2522" : "#f0f1ec";
  return {
    "editor.background": dark ? "#1a1f1c" : "#f4f5f0",
    "editorHoverWidget.background": raised,
    "editorSuggestWidget.background": raised,
    "editorWidget.background": raised,
    "focusBorder": dark ? "#8cc9a1" : "#22623d",
  };
}

function setTheme() {
  const dark = document.documentElement.dataset.theme !== "light";
  monaco.editor.setTheme(dark ? THEMES.dark : THEMES.light);
}

/** An editor in a page. */
export interface Editor {
  getCode(): string;
  setCode(code: string): void;
  /**
   * Compiles the code to JavaScript, whether or not its types are right, and
   * counts the mistakes.
   */
  compile(): Promise<{ script: string; mistakes: number }>;
}

/**
 * Makes an editor that is as high as its text.
 *
 * @param element Where to put it. What is in there is replaced.
 * @param code The text to begin with.
 * @param base The path of the site.
 * @param onRun Called for Ctrl+Enter, or Cmd+Enter.
 */
export async function createEditor(
  element: HTMLElement,
  code: string,
  base: string,
  onRun: () => void,
): Promise<Editor> {
  await Promise.all([
    loadTypes(base),
    highlighter ??= loadHighlighter(),
    document.fonts.load(`${FONT_SIZE}px "IBM Plex Mono"`),
  ]);
  const model = monaco.editor.createModel(
    code,
    "typescript",
    monaco.Uri.parse(`file:///example_${count++}.ts`),
  );
  element.replaceChildren();
  const editor = monaco.editor.create(element, {
    model,
    ariaLabel: "Code of the example. Press Ctrl+M to move on with Tab.",
    automaticLayout: true,
    // So that lists and hovers can be larger than the editor.
    fixedOverflowWidgets: true,
    folding: false,
    fontFamily: '"IBM Plex Mono", monospace',
    fontSize: FONT_SIZE,
    lineHeight: LINE_HEIGHT,
    lineNumbersMinChars: 3,
    minimap: { enabled: false },
    overviewRulerLanes: 0,
    padding: { top: PADDING, bottom: PADDING },
    renderLineHighlight: "none",
    scrollBeyondLastLine: false,
    scrollbar: { alwaysConsumeMouseWheel: false, vertical: "hidden" },
    stickyScroll: { enabled: false },
    tabSize: 2,
  });
  const resize = () => {
    element.style.height = `${editor.getContentHeight()}px`;
  };
  editor.onDidContentSizeChange(resize);
  resize();
  editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, onRun);
  editor.focus();
  return {
    getCode: () => model.getValue(),
    setCode: (text) => model.setValue(text),
    compile: async () => {
      const getWorker = await getTypeScriptWorker();
      const worker = await getWorker(model.uri);
      const name = model.uri.toString();
      const [{ outputFiles }, syntax, semantics] = await Promise.all([
        worker.getEmitOutput(name),
        worker.getSyntacticDiagnostics(name),
        worker.getSemanticDiagnostics(name),
      ]);
      return {
        script: outputFiles[0].text,
        mistakes: syntax.length + semantics.length,
      };
    },
  };
}
