# Curated ontology approval bundles

This workflow turns a reviewed physical ontology and one exact relational-schema
snapshot into an inspectable, secret-free package for an ArangoDB operator. It
does not give r2g permission to run the package on the operator's behalf.

**Status (2026-12-25).** The whole path works from the command line and the Studio
together. Import, reconciliation, project creation and rebase (PRD P6.11–P6.13,
P6.15) are in the Studio. The package (P6.14) is built, approved and run with
`r2g bundle`; the Studio does not build it yet. Import needs
relational-schema-analyzer 0.17, 0.18, 0.19, 0.20 or 0.21 with its `owl` extra,
which `pip install 'r2g-arango[ui,ontology]'` installs; without it, import is
refused with a message naming the missing package.

## What must be ready

- r2g installed with its `ontology` extra (relational-schema-analyzer 0.17, 0.18,
  0.19, 0.20 or 0.21 with `owl`), for example `pip install 'r2g-arango[snowflake,ui,ontology]'`.
- A Snowflake source: registered with its connection, or without one from a schema
  file (`r2g source add --offline`, then `r2g source snapshot --from-file`). Enable
  **Include views** before taking the
  snapshot when the ontology maps views or materialized views.
- A reviewed RSA key overlay when Snowflake does not declare every primary,
  unique, and foreign key used by the mapping. Pending review candidates are
  not executable keys.
- The ontology's root document and every locally imported ontology document.
  r2g never fetches an `owl:imports` URL.
- A registered ArangoDB target that uses a dedicated database, not `_system`.

## Studio sequence

1. In `/workspace`, right-click **Sources**, add the Snowflake source, and take
   a snapshot.
2. Right-click the source and attach the reviewed key overlay. Take a new
   snapshot after changing keys; an old snapshot remains immutable.
3. Right-click **Ontologies**, choose **Import ontology**, and upload the root
   document plus its local imports. Supply the equivalent Turtle or RDF/XML
   closure when both serializations are governed artifacts.
4. Right-click the imported ontology and validate it against the exact source
   snapshot. Resolve every missing table/view, column, object-kind mismatch,
   ambiguous identity, and relationship blocker.
5. Add or select the ArangoDB target. Its endpoint, database, and username are
   copied into the project for audit; credentials remain in the encrypted
   catalog and never enter an approval package.
6. Create the project from the ontology. r2g pins the reconciled snapshot and
   compiles ontology terms, field renames, collection identity, and
   relationships into the mapping.
7. Review and save the mapping. Use **Rebase to latest snapshot** only when the
   source schema has intentionally changed; rebasing reruns reconciliation and
   invalidates approval of the old inputs.
8. Build the package from the saved mapping, not an unsaved browser draft:

   ```sh
   r2g bundle create PROJECT -o package.zip
   ```

   For a source registered without a connection, add `--snowflake-account`,
   `--snowflake-database` and `--snowflake-schema`.
9. Give the ZIP to the operator who can reach both systems. Its README lists the
   four commands they run: `inspect`, `approve`, `extract` and `load`.

## What is in the package

| File | Holds |
|---|---|
| `README.md` | what it does, and how to run it |
| `extract.sql` | every query it will run, for review |
| `import.sh` | the `arangoimport` commands |
| `plan.json` | the queries, files, collections and graph, as they run |
| `mapping.yaml` | the saved mapping, with sensitive columns left out |
| `preflight.json` | the reconciliation report and which columns were left out |
| `schema/`, `ontology/` | the pinned snapshot, the reviewed key overlay and the ontology files |
| `manifest.json` | the source, the target, the r2g version and every file's SHA-256 |
| `SHA256SUMS` | the same checksums, for `shasum -a 256 -c` |

It holds no rows and no credentials. The same inputs give the same ZIP, byte for byte.

## Approval boundary

The content root is the SHA-256 of `manifest.json`, which lists the SHA-256 of
every other file. Changing any input gives a different root, and an approval
of the old root is refused.

The checksums and the approval record catch mix-ups and later changes. They are
not a signature: someone who can rewrite the ZIP, the approval and the extracted
files can make them agree. Where that matters, sign the ZIP and the approval with
your own tool.

## Runtime safety

**Extraction** names every column it reads and leaves out the ones the mapping
excludes. Unmasked columns classified above the threshold are excluded unless the
package was built with `--allow-sensitive`. A sensitive column that is part of a
key cannot be left out; `create` and `inspect` name it.

It stops, and removes what it wrote, if:

- the connection is to another Snowflake account than the approved one;
- a key repeats, which would merge rows. This is checked before any row is read. A
  table with soft deletes is not checked, because a deleted row may repeat a live
  row's key; if two live rows share one, the load stops instead;
- a row has no value for its key, or a value that does not fit its column's type.

It writes one file of finished documents or edges per collection, made by the code
every r2g load uses, so a packaged load stores what a direct load does. The files
appear only once all of them are complete, with a receipt of the query IDs, row
counts, sizes and SHA-256 values.

Tables are read one after another, not at one moment. A row added in between can
leave an edge pointing at a document that was not read.

**Load** first checks the approval, the files against the receipt, and the target. It
refuses a target whose collections hold documents, or whose graph has another
definition. It uses the target the package names, whatever the shell's environment
says. It stops at the first rejected row or repeated key, then compares the stored
counts with the extracted ones and reports how many edges point at no document.

It never deletes loaded data. After a load that stopped part-way, empty the
collections before loading again.

Extraction and load both need the r2g version that built the package.

Keep the package apart from the runtime folder. That folder holds rows, which may be
regulated data and must follow your organization's normal retention, encryption and
deletion policy. The files are readable only by the user who extracted them.
