# orca-datanoa-h2

Browse, query and edit **H2 databases** from [Orca](https://orca.dev), with the
[Datanoa Studio](https://github.com/Thanhh2615/orca-datanoa) plugin.

Datanoa has no H2 driver, but it accepts a driver of your own ("bring your own driver", BYOD). This repo is
that driver. It talks to H2 through a small Java program over JDBC, so **any H2 JDBC URL works**, including
`;AUTO_SERVER=TRUE`, which lets you open a database your application is already using.

## Requirements

- **A JDK, Java 11 or newer.** The Java side runs straight from its source file, which needs a JDK, not
  just a JRE.
- **An H2 jar, the same version as your application uses.** By default the adapter takes the newest
  one in your local Maven repository (`~/.m2/repository/com/h2database/h2/`).

To choose the jar or the Java yourself, copy `h2-adapter.example.json` to `h2-adapter.json` and edit it:

```json
{ "h2Jar": "C:/path/to/h2-2.2.224.jar", "java": "C:/path/to/jdk/bin/java.exe" }
```

Both entries are optional. Without `java`, the adapter uses `JAVA_HOME`, then `java` on the PATH.

## Setup

1. **Get the code**: clone this repo anywhere on your machine.
2. **Register the adapter in Datanoa**: open **Driver Manager** (or **New Connection** → **Custom
   Adapter**) and enter the path to `h2-adapter.mjs`. Click **Inspect**: the file it shows must end in
   `h2-adapter.mjs`. Then click **Trust & Verify**.
3. **Create a connection** with the driver **Custom Adapter**:

   | Field | What to enter |
   |---|---|
   | **HTTP(S) Endpoint URL (Optional)** | Your JDBC URL, e.g. `jdbc:h2:file:C:/work/app/data/appdb;AUTO_SERVER=TRUE` |
   | **User** | The database user, e.g. `sa` |
   | **Password** | The database password (here, not inside the URL) |
   | **Database** | The schema to show, usually `PUBLIC` |
   | Host, Port, SSL | Leave as they are: not used |

   Ignore the label of the URL field: it says "HTTP(S)" and "Optional" because Datanoa shares it with
   other engines, but for H2 it is **required** and takes your JDBC URL as is.

The first connection takes a second or two while Java starts.

## What you can do

| Feature | Datanoa today (1.4.2) | Datanoa with capability support |
|---|---|---|
| Schemas, tables, views, sequences | ✅ | ✅ |
| Table details: columns, keys, indexes, foreign keys, checks, DDL | ✅ | ✅ |
| Browse data with filters and sorting | ✅ | ✅ |
| SQL editor: scripts, several results, cancel, timeout, `INSERT`/`UPDATE`/`DELETE` | ✅ | ✅ |
| ER diagram, local MCP server for AI agents | likely, not tested | likely, not tested |
| Edit data in the grid | ❌ | ✅ |
| Transactions: Begin, Commit, Rollback, Auto-Commit | ❌ | ✅ |

**Why the two columns?** The adapter supports grid editing and transactions, but Datanoa 1.4.2 switches
both off for every custom driver. It also shows a "Custom BYOD: Empty stub" notice, which you can ignore.
The adapter announces what it supports (`capabilities: { gridEdit: true, transactions: true }`), and a
Datanoa that reads this announcement turns both features on. Upstream Datanoa does not read it yet.

**How grid edits behave:**

- Only tables with a primary key can be edited. Views and tables without one stay read-only.
- If someone else changed a row after you loaded it, your edit is refused instead of overwriting theirs.
- Several pending changes are saved together: either all of them succeed, or none do.

## How it works

- `h2-adapter.mjs` is the driver Datanoa loads. For each connection, it starts the Java side and builds
  the SQL for listing tables, browsing pages and saving edits.
- `H2Bridge.java` is the Java side. It opens your JDBC URL and answers one JSON request per line, on
  standard input and output. It keeps two connections to the database: one for your queries, edits and
  transactions, and one for browsing. Cancelling a query stops it at once.
- The password goes to the Java side over standard input, so it never shows up in the process list.

## Test

```sh
node --test test/
```

The test starts a Java process that opens a temporary H2 database with `AUTO_SERVER=TRUE`, standing in
for your application. Then it checks the adapter against that database: listing, browsing, scripts,
cancel, timeout, cell edits, saving several changes, and transactions.

## Troubleshooting

**Connected, but no tables show up.**
Datanoa is not running this adapter but a placeholder it generated. When you give it a folder and use
its "create starter" option, it writes its own `index.mjs` (which connects instantly and lists nothing)
and a `package.json` pointing to it. Fix: restore this repo's `package.json`, delete `index.mjs`, click
**Inspect** again and check that the file ends in `h2-adapter.mjs`.

**"Cannot start Java (java): spawn java ENOENT".**
Orca does not always see the `JAVA_HOME` or PATH of your terminal, for example when Java comes from
SDKMAN. Fix: set `"java"` in `h2-adapter.json` to the full path of `java.exe`. Prefer the real JDK
folder over a symlink.

**Use the same H2 version as your application.**
When your application has the database open, the adapter goes through the application's H2. When it
does not, the adapter opens the file itself, with its own H2 jar. A newer H2 may change a file so that
the application's older H2 can no longer read it, and H2 1.4.x and 2.x files are not compatible at all.
Fix: point `h2Jar` to the version your application ships (look in its `WEB-INF/lib` or its
dependencies).

**A typo in the file name creates a new, empty database.**
H2 creates a database file when it does not exist. Fix: add `;IFEXISTS=TRUE` to the URL, to get an
error instead.

**"Table not found" for a table you can see.**
H2 stores names exactly as created. A table created as `"Person"` must be written with quotes:
`SELECT * FROM "Person"`. Without quotes, H2 looks for `PERSON`.

**The row counts in the table list look wrong.**
They are estimates from H2. Open the table, or run `SELECT COUNT(*)`, for the real number.

**Datanoa refuses the adapter after an update.**
Datanoa remembers the exact content of `h2-adapter.mjs` when you trust it. After any change to that
file, click **Inspect** and **Trust & Verify** again. Changes to `h2-adapter.json` do not need this.

## License

MIT, see [LICENSE](LICENSE).
