const FOLDER = new URL("../examples/", import.meta.url);

/** The names of all examples, such as `quickstart` and `server/http`. */
export async function listExamples(folder = ""): Promise<string[]> {
  const names: string[] = [];
  for await (const entry of Deno.readDir(new URL(folder, FOLDER))) {
    if (entry.isDirectory) {
      names.push(...await listExamples(`${folder}${entry.name}/`));
    } else if (entry.name.endsWith(".ts")) {
      names.push(folder + entry.name.slice(0, -".ts".length));
    }
  }
  return names.sort();
}

/** What an example has to log. */
export function readOutput(name: string): Promise<string> {
  return Deno.readTextFile(new URL(`${name}.out`, FOLDER));
}
