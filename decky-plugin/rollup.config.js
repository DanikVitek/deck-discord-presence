import { readFileSync, rmSync } from "node:fs";
import commonjs from "@rollup/plugin-commonjs";
import json from "@rollup/plugin-json";
import { nodeResolve } from "@rollup/plugin-node-resolve";
import replace from "@rollup/plugin-replace";
import typescript from "@rollup/plugin-typescript";
import MagicString from "magic-string";

const manifest = JSON.parse(readFileSync("./plugin.json", "utf-8"));

const EXTERNAL_GLOBALS = {
  react: "SP_REACT",
  "react/jsx-runtime": "SP_JSX",
  "react-dom": "SP_REACTDOM",
  "@decky/ui": "DFL",
  "@decky/manifest": JSON.stringify(manifest),
};

function cleanDistPlugin() {
  return {
    name: "clean-dist",
    buildStart() {
      rmSync("./dist", { recursive: true, force: true });
    },
  };
}

/**
 * Rewrites top-level ESM imports of Decky/Steam host globals into `const`
 * bindings referencing the globals injected by Decky Loader at runtime.
 */
function deckyExternalsPlugin() {
  return {
    name: "decky-externals",
    renderChunk(code) {
      const ast = this.parse(code);
      const s = new MagicString(code);
      let changed = false;

      for (const node of ast.body) {
        if (node.type !== "ImportDeclaration") continue;
        const source = node.source?.value;
        if (typeof source !== "string" || !(source in EXTERNAL_GLOBALS)) {
          continue;
        }
        const globalExpr = EXTERNAL_GLOBALS[source];
        const bindings = [];
        const named = [];

        for (const spec of node.specifiers) {
          if (
            spec.type === "ImportDefaultSpecifier" ||
            spec.type === "ImportNamespaceSpecifier"
          ) {
            bindings.push(`const ${spec.local.name} = ${globalExpr};`);
          } else if (spec.type === "ImportSpecifier") {
            const importedName =
              spec.imported.type === "Identifier"
                ? spec.imported.name
                : JSON.stringify(spec.imported.value);
            const localName = spec.local.name;
            if (importedName === "default") {
              bindings.push(`const ${localName} = ${globalExpr};`);
            } else if (importedName === localName) {
              named.push(localName);
            } else {
              named.push(`${importedName}: ${localName}`);
            }
          }
        }

        if (named.length > 0) {
          bindings.push(`const { ${named.join(", ")} } = ${globalExpr};`);
        }

        s.overwrite(node.start, node.end, bindings.join("\n"));
        changed = true;
      }

      if (!changed) return null;
      return {
        code: s.toString(),
        map: s.generateMap({ hires: true }),
      };
    },
  };
}

export default {
  input: "./src/index.tsx",
  plugins: [
    cleanDistPlugin(),
    typescript(),
    json(),
    commonjs(),
    nodeResolve({
      browser: true,
    }),
    replace({
      preventAssignment: true,
      "process.env.NODE_ENV": JSON.stringify(
        process.env.NODE_ENV || "production",
      ),
    }),
    deckyExternalsPlugin(),
  ],
  context: "window",
  external: Object.keys(EXTERNAL_GLOBALS),
  treeshake: {
    preset: "smallest",
  },
  output: {
    dir: "dist",
    format: "esm",
    sourcemap: true,
    sourcemapPathTransform: (relativeSourcePath) =>
      relativeSourcePath.replace(
        /^\.\.\//,
        `decky://decky/plugin/${encodeURIComponent(manifest.name)}/`,
      ),
    exports: "default",
  },
};
