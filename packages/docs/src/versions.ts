/** The versions of the site, which build_versions.ts puts next to each other. */

/** One version that the site has. */
export interface Version {
  /** What the sidebar shows, such as `1.2.0`. */
  label: string;
  /** Its folder, such as `/1.2.0/`. */
  path: string;
}

/** What to build, and where the releases without a folder lead. */
export interface Plan {
  /** The newest release of the last major versions, with the newest first. */
  releases: string[];
  /**
   * The folder for each other release: that of the same major version, or the
   * main site for a major version that is no longer built.
   */
  redirects: Record<string, string>;
}

/** How many major versions have a folder. Each makes a deployment longer. */
const MAJOR_VERSIONS = 2;

const parse = (tag: string) => tag.split(".").map(Number);

/**
 * Chooses which releases to build.
 *
 * @param tags Git tags. What is not a release such as `1.2.0` is left out.
 */
export function planVersions(tags: string[]): Plan {
  const releases: string[] = [];
  const redirects: Record<string, string> = {};
  const sorted = tags.filter((tag) => /^\d+\.\d+\.\d+$/.test(tag))
    .sort((a, b) => {
      const [left, right] = [parse(a), parse(b)];
      const index = left.findIndex((part, index) => part !== right[index]);
      return index < 0 ? 0 : right[index] - left[index];
    });
  for (const tag of sorted) {
    const newest = releases.find((one) => parse(one)[0] === parse(tag)[0]);
    if (newest !== undefined) {
      redirects[tag] = `/${newest}/`;
    } else if (releases.length < MAJOR_VERSIONS) {
      releases.push(tag);
    } else {
      redirects[tag] = "/";
    }
  }
  return { releases, redirects };
}
