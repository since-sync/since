---
title: Install
parent: Client SDK
nav_order: 1
description: "Install the Since client SDK for Node, React Native or Expo."
---

# Install the client SDK

<span class="label label-green">Available</span> as a preview, on npm as `@since-sync/client`.

{: .note }
You need Node 22.6 or later (higher is fine). `better-sqlite3` uses a prebuilt file where one exists for your machine; where none exists it compiles, and then you also need a C compiler. Step 0 of [Try it all on one Mac]({% link examples/try-on-mac.md %}) shows how to check each Mac tool.

## Step 1: Make an app folder

```sh
mkdir -p /tmp/since-app && cd /tmp/since-app
npm init -y >/dev/null && npm pkg set type=module
```

You should see: a `package.json` file in `/tmp/since-app`.

## Step 2: Install the SDK and a SQLite driver

```sh
npm install @since-sync/client better-sqlite3
```

You should see: `npm` finishes with no error, and a `node_modules` folder with `@since-sync/client` inside it.

In an existing app, run only that one command in the app's folder.

## Building it from source instead

Only if you want to change the SDK or try a commit that is not released yet:

```sh
git clone --depth 1 --branch main https://github.com/since-sync/since-js /tmp/since-js && (cd /tmp/since-js && npm install && npm run build)
npm install better-sqlite3 /tmp/since-js
```

## What you installed

`better-sqlite3` is the SQLite driver used on Node. The client SDK reads the handle you pass to it. On a phone you pass the handle from `op-sqlite` or `expo-sqlite`. See [Platforms]({% link client/platforms.md %}).

## Next

Continue with [First sync]({% link client/first-sync.md %}).
