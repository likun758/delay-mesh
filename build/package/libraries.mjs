// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
// Writes the SBOM and THIRD-PARTY.txt of a package, and fails if a license is not allowed or if the
// libraries are not exactly those in the package:
//
//   libraries.mjs server <lib directory> <SBOM of Maven> <SBOM> <THIRD-PARTY.txt>
//   libraries.mjs web <licenses.txt of Vite> <version> <SBOM> <THIRD-PARTY.txt>

import { readdirSync, readFileSync, writeFileSync } from "node:fs";

const OWN_GROUP = "com.delaymesh";

function fail(message) {
  console.error(`ERROR: ${message}`);
  process.exit(1);
}

/** The CI checks new dependencies against the same list. */
function allowedLicenses() {
  const workflow = readFileSync(".github/workflows/ci.yml", "utf8");
  const list = /^( *)allow-licenses: >-\n((?:\1 .*\n)+)/m.exec(workflow);
  if (!list) fail(".github/workflows/ci.yml has no allow-licenses");
  return new Set(list[2].split(",").map((license) => license.trim()));
}

/**
 * Returns the licenses of a component, of which the user can choose one. Of the SPDX expressions,
 * only a list with OR is such a choice. All others have to be read by a person.
 */
function licensesOf(component) {
  return (component.licenses ?? []).flatMap(({ expression, license }) => {
    if (!expression) return [license.id ?? license.name];
    const choices = expression.replace(/^\((.*)\)$/, "$1").split(" OR ");
    if (!choices.every((choice) => /^[\w.+-]+( WITH [\w.-]+)?$/.test(choice))) {
      fail(`${component.name} has licenses that are not only a list with OR: ${expression}`);
    }
    return choices;
  });
}

function nameOf(component, separator) {
  return component.group ? component.group + separator + component.name : component.name;
}

/** Writes both files. Own components are part of the SBOM, but not of THIRD-PARTY.txt. */
function write(sbom, separator, sbomFile, thirdPartyFile) {
  const allowed = allowedLicenses();
  const lines = [];
  for (const component of sbom.components.filter((c) => c.group !== OWN_GROUP)) {
    const name = `${nameOf(component, separator)} ${component.version}`;
    const licenses = licensesOf(component);
    if (!licenses.some((license) => allowed.has(license))) {
      fail(`${name} has no license that is allowed: ${licenses.join(", ") || "none is known"}`);
    }
    lines.push(`${licenses.map((license) => `(${license})`).join(" ")} ${name}`);
  }
  writeFileSync(sbomFile, `${JSON.stringify(sbom, null, 2)}\n`);
  writeFileSync(
    thirdPartyFile,
    `This package contains the following libraries. If there are several licenses in front of one,\n` +
      `each of them can be chosen.\n\n${lines.join("\n")}\n`,
  );
}

/** The list of Maven, reduced to what is always the same. */
function server(libDirectory, mavenSbom, ...files) {
  const sbom = JSON.parse(readFileSync(mavenSbom, "utf8"));
  delete sbom.serialNumber;
  delete sbom.metadata.timestamp;
  const listed = [sbom.metadata.component, ...sbom.components]
    .map((component) => `${component.name}-${component.version}.jar`)
    .sort();
  const actual = readdirSync(libDirectory).sort();
  const different = [
    ...listed.filter((jar) => !actual.includes(jar)),
    ...actual.filter((jar) => !listed.includes(jar)),
  ];
  if (different.length || listed.length !== actual.length) {
    fail(`lib and the SBOM of Maven differ: ${different.join(", ")}`);
  }
  write(sbom, ":", ...files);
}

/** What Vite has put into the files. The lock file also has what is only used for the build. */
function web(licensesFile, version, ...files) {
  const locked = Object.entries(
    JSON.parse(readFileSync("delaymesh-admin-web/package-lock.json", "utf8")).packages,
  );
  const headings = readFileSync(licensesFile, "utf8").match(/^## .*$/gm) ?? [];
  const components = headings.map((heading) => {
    const [, group, name, libraryVersion, license] =
      /^## (?:(@[^/ ]+)\/)?([^/ ]+) - (\S+) \((.+)\)$/.exec(heading) ??
      fail(`licenses.txt has a line that is not understood: ${heading}`);
    const fullName = group ? `${group}/${name}` : name;
    // An entry only has a name if its directory has another one.
    const [, entry] =
      locked.find(
        ([path, { name: realName = path.replace(/^.*node_modules\//, ""), version: other }]) =>
          realName === fullName && other === libraryVersion,
      ) ?? fail(`package-lock.json does not contain ${fullName} ${libraryVersion}`);
    const purl = `pkg:npm/${fullName.replace("@", "%40")}@${libraryVersion}`;
    return {
      type: "library",
      "bom-ref": purl,
      ...(group && { group }),
      name,
      version: libraryVersion,
      hashes: [
        {
          alg: "SHA-512",
          content: Buffer.from(entry.integrity.replace(/^sha512-/, ""), "base64").toString("hex"),
        },
      ],
      licenses: [
        / (OR|AND|WITH) /.test(license) ? { expression: license } : { license: { id: license } },
      ],
      purl,
    };
  });
  if (!components.length) fail("licenses.txt names no library");
  const own = `pkg:npm/delaymesh-admin-web@${version}`;
  const sbom = {
    bomFormat: "CycloneDX",
    specVersion: "1.6",
    version: 1,
    metadata: {
      component: {
        type: "application",
        "bom-ref": own,
        name: "delaymesh-admin-web",
        version,
        licenses: [{ license: { id: "Apache-2.0" } }],
        purl: own,
      },
    },
    components,
  };
  write(sbom, "/", ...files);
}

const [mode, ...options] = process.argv.slice(2);
({ server, web })[mode](...options);
