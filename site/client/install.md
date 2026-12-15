---
title: Install
parent: Client SDK
nav_order: 1
---

# Install the client SDK

<span class="label label-green">Available</span> as a preview, built from source.

{: .note }
You need Node 22.6 or later (higher is fine), `git` and a C compiler. Step 0 of [Try it all on one Mac]({% link examples/try-on-mac.md %}) shows how to check each Mac tool and install only the ones that are missing. `better-sqlite3` uses a prebuilt file where it can, and builds one otherwise. The package is not published to npm yet, so you build it once from its repository and then use it by path.

## Step 1: Build the SDK

The `since-js` repository is private. Check your access first:

```sh
git ls-remote https://github.com/since-sync/since-js
```

You should see: a list of branches. If you see `repository not found` or a password prompt, sign in with `gh auth login` (install the GitHub CLI with `brew install gh`), or use the SSH address `git@github.com:since-sync/since-js.git` in the `git clone` command below.

Then build it:

```sh
git clone --depth 1 --branch main https://github.com/since-sync/since-js /tmp/since-js && (cd /tmp/since-js && npm install && npm run build)
```

You should see: `npm` finishes with no error. A `dist` folder appears in `/tmp/since-js`.

## Step 2: Make an app folder

```sh
mkdir -p /tmp/since-app && cd /tmp/since-app
npm init -y >/dev/null && npm pkg set type=module
npm install better-sqlite3 /tmp/since-js
```

You should see: a `node_modules` folder in `/tmp/since-app`, with `@since-sync/client` inside it.

## What you installed

`better-sqlite3` is the SQLite driver used on Node. The client SDK reads the handle you pass to it. On a phone you pass the handle from `op-sqlite` or `expo-sqlite`. See [Platforms]({% link client/platforms.md %}).

## Next

Continue with [First sync]({% link client/first-sync.md %}).
