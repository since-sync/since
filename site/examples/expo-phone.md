---
title: On a phone with Expo
parent: Examples
nav_order: 1.5
---

# Run the to-do app on a phone with Expo

<span class="label label-yellow">In development</span> The client SDK has only run in Node and in tests so far. This page is the first run on the iOS simulator and on a real phone. Expect to find problems, and report them with the brief at the end.

This page takes you from the working server of [Try it all on one Mac]({% link examples/try-on-mac.md %}) to a small app on the iOS simulator and on your phone. The app has one screen: a list of tasks, an Add button, tap-to-tick, pull down to sync, and a line at the top that says whether it is online and synced. It uses `expo-sqlite` for the local database and the SDK's React Native connectivity watcher.

You will test six things at the end: the first sync, a task added on the phone, a change made in the database, airplane mode, the app in the background, and a restart with no server.

## Step 0: What you need

1. Everything from [Try it all on one Mac]({% link examples/try-on-mac.md %}), Steps 0 to 9, done, with the server still running in terminal 1. Node 22.6 or higher.
2. For the **simulator**: Xcode from the App Store, opened once, with an iOS simulator installed. Check:

   ```sh
   xcrun simctl list devices available | head -5
   ```

   You should see: a list with lines such as `iPhone 16 (...)`. If it prints nothing, open Xcode, then Settings, then Platforms, and install an iOS simulator.
3. For a **real phone**: the **Expo Go** app from the App Store, on a phone that is on the **same Wi-Fi as the Mac**. Do not use a guest Wi-Fi: those often stop devices from seeing each other.

4. For the **Android emulator**: Android Studio, opened once, with one virtual device made in its Device Manager. Check:

   ```sh
   ~/Library/Android/sdk/emulator/emulator -list-avds
   ```

   You should see: at least one name, such as `Pixel_8`. If the file is not there, Android Studio is not installed. If it prints nothing, open Android Studio, then More Actions, then Virtual Device Manager, and create a device.

   A name in the list does not prove the device works: the list is read from small files that stay behind when a device's data is deleted. Start the device once to be sure (use a name from the list):

   ```sh
   ~/Library/Android/sdk/emulator/emulator @Pixel_8
   ```

   You should see: a phone window that reaches the Android home screen. If it quits at once, delete that device in the Virtual Device Manager and create a new one.

You can do the simulator, the emulator, the phone, or any of them.

**Ports.** This page uses port 8080 for the Since server and lets Expo's Metro use 8081. If 8080 is taken, start the server with `--listen :8082` (or any free port) and use that number everywhere this page says 8080. If 8081 is taken, Expo asks whether to use the next free port: answer yes, or add `-- --port 8083` to the `npm` command.

**A second device.** The checks assume the database holds only the two seeded tasks. Before you repeat the checks on another device, put the table back:

```sh
psql -d todo -c "DELETE FROM tasks WHERE title NOT IN ('Buy milk', 'Fix the gate today', 'Fix the gate')"
psql -d todo -c "UPDATE tasks SET title = 'Fix the gate', done = false, updated_at = now() WHERE title = 'Fix the gate today'"
``` The steps say which parts are for which.

{: .note }
Expo Go works for a first try. A development build (Step 6, option C) is closer to a real app, and is the better test if you have a free Apple developer account set up in Xcode.

## Step 1: Check that the server is running and who can reach it

In terminal 1 the server must still be running from Step 9 of the Mac page. In terminal 2, in the `since` folder:

```sh
curl -s -o /dev/null -w "%{http_code}\n" localhost:8080/sync/check
```

You should see: `401`. (The server answers, and says you need a token.) If you see `000`, the server is not running: start it as in Step 9 of the Mac page.

Now look at the address the server listens on. In terminal 1 find the line with `since listening`:

- `"addr":"0.0.0.0:8080"` or `"addr":"[::]:8080"`: the server listens on all addresses. A phone can reach it. Go on.
- `"addr":"127.0.0.1:8080"`: you started it with `--listen 127.0.0.1:8080`. Only the Mac itself can reach it. For the phone, press Control-C and start it again without `--listen`: `./since serve --config examples/todo/since.json`.

The first time a server that listens on all addresses starts, macOS may ask whether `since` may accept incoming network connections. Click **Allow**. If you clicked Deny by mistake, open System Settings, then Network, then Firewall, then Options, and set `since` to allow incoming connections.

{: .note }
The simulator can use `localhost` and does not need any of this. Only a real phone does.

## Step 2: Find the Mac's Wi-Fi address (real phone only)

```sh
ipconfig getifaddr en0
```

You should see: an address such as `192.168.1.23`. Call it the Mac address from here on. If nothing prints, your Wi-Fi is not `en0`: try `ipconfig getifaddr en1`, or open System Settings, Wi-Fi, Details and read the IP address.

Now check from the phone. Open Safari on the phone and go to `http://192.168.1.23:8080/sync/check` (use your address).

You should see: a short error text from the server (the answer is 401, "unauthorized" or similar). Any answer means the phone reached the server. If the page never loads and times out, the phone cannot reach the Mac: check the Wi-Fi is the same network, turn off a VPN on either device, and check the firewall in Step 1.

## Step 3: Make a token

In terminal 2, in the `since` folder, with the secret from Step 7 of the Mac page:

```sh
SINCE_JWT_SECRET=$SINCE_JWT_SECRET python3 examples/todo/token.py red
```

You should see: one long line with two dots in it. Copy the whole line. It is a token for team `red`, and it works for one hour. When it stops working the app's top line says the token was refused: make a new one the same way and paste it again in Step 5.

## Step 4: Get the app and install it

The app is in the `since-js` repository, on the branch `beta/integration`. In terminal 2:

```sh
cd /path/to/since-js
git fetch origin
git checkout beta/integration
git branch --show-current
npm ci
cd examples/expo-todo
npm install
npm run link-client
```

You should see: the branch name `beta/integration`; then `npm run link-client` ends with `The client is installed in node_modules/@since-sync/client`. It builds the SDK, packs it, and installs the packed copy into the app. The first run takes a few minutes.

{: .warning }
Run `npm run link-client` again after every `npm install` (a plain `npm install` removes the SDK from the app) and after every change to the SDK.

Check the app compiles:

```sh
npm run check
```

You should see: no output and no error.

## Step 5: Put the address and the token in the app

Open `examples/expo-todo/App.tsx` in any text editor. The top of the file has two lines to change:

```ts
const SERVER_URL = "http://localhost:8080";
const TOKEN = "PASTE_THE_TOKEN_HERE";
```

- Simulator: leave `SERVER_URL` as it is.
- Real phone: change it to the Mac address from Step 2, for example `"http://192.168.1.23:8080"`. Do not use `localhost` on a phone: on the phone, `localhost` means the phone itself.
- Android emulator: change it to `"http://10.0.2.2:8080"`. Inside the emulator, `localhost` means the emulator itself, and `10.0.2.2` is the Mac.
- Replace `PASTE_THE_TOKEN_HERE` with the token from Step 3, inside the quotes.

You should see: nothing yet. Save the file.

## Step 6: Start the app

In `examples/expo-todo`:

**A. The iOS simulator**

```sh
npm run ios
```

You should see: Metro prints a QR code, the Simulator app opens, and after a minute the app opens with the title **Tasks**. The first time it may ask you to install Expo Go in the simulator: say yes.

**B. A real phone with Expo Go**

```sh
npm start
```

You should see: a QR code in the terminal. Install Expo Go on the phone first: without it the Camera app says "No usable data found" for a code that is correct. Then open the Camera app, point it at the code, and tap the banner that appears. Expo Go opens and loads the app. The first time, iOS asks whether Expo Go may find and connect to devices on your local network. Tap **Allow**. If you tapped Don't Allow, turn it on in Settings, then Expo Go, then Local Network.

On an Android phone, install **Expo Go** from the Play Store, open it, and tap **Scan QR code**. Everything else on this page is the same; Airplane mode is in the quick settings you pull down from the top.

If the terminal says you are signed in to Expo CLI but not to Expo Go, you can ignore it: the app opens without signing in. If it does not open, sign in to Expo Go with the same account, or run `npx expo logout` on the Mac and scan again.

If Expo Go says the project needs a newer version or a different SDK version, update Expo Go in the App Store and scan again.

**D. The Android emulator**

```sh
export ANDROID_HOME=~/Library/Android/sdk
export PATH=$PATH:$ANDROID_HOME/platform-tools:$ANDROID_HOME/emulator
npm run android
```

You should see: the emulator window opens (Expo starts the first virtual device if none is running), Expo Go is installed in it, and the app opens with the title **Tasks**. The first start of an emulator takes a few minutes.

In the checks below, do what the page says for a real phone, with these differences. Airplane mode: pull down twice from the top of the emulator screen and tap the airplane, or run `adb shell cmd connectivity airplane-mode enable` (and `disable` to end it). Home: the circle button, or `adb shell input keyevent KEYCODE_HOME`. Force-quit: the square button, then flick the app up.

**C. A development build (optional, not tested)**

```sh
npx expo run:ios
```

This builds the app with Xcode into the simulator. For a phone, plug it in and run `npx expo run:ios --device`. It needs a free Apple developer account added in Xcode, and the phone in developer mode.

In every case you should see: the screen **Tasks**. The line under the title says `Online, syncing` for a moment, then `Online, synced`. If it says `Last error: ...` in red, go to Fixing problems at the end.

## Check 1: The first sync shows the seeded tasks

Do nothing. Look at the screen.

You should see: `Online, synced` in green, and two tasks, **Buy milk** and **Fix the gate**. The `blue` team's row is not there. In terminal 1 the server log shows a `pull` line with `"status":200`.

## Check 2: A task added on the phone reaches the database

1. In the app type `Phone task one` in the box and tap **Add**.

   You should see: the task appears in the list at once.

2. Wait five seconds. In terminal 2, in the `since` folder (with the `PG` exports from Step 4 of the Mac page):

   ```sh
   psql -d todo -c "select title, done, team_id from tasks order by updated_at"
   ```

   You should see: a row `Phone task one`, `f`, `red`. In terminal 1 there is a `push` line with `"applied":1`.

3. Tap **Phone task one** in the app so it shows `[x]`. Wait five seconds and run the `psql` line again.

   You should see: `done` is `t` for that row.

If the row does not reach the database after twenty seconds, pull down on the list to force a sync and run `psql` again. Write down whether the pull-down was needed: it means the app did not notice its own write.

## Check 3: A change made in the database reaches the phone

```sh
psql -d todo -c "INSERT INTO tasks (team_id, title) VALUES ('red', 'Added in db')"
psql -d todo -c "UPDATE tasks SET title = 'Fix the gate today', updated_at = now() WHERE title = 'Fix the gate'"
```

You should see: within about fifteen seconds, with no touch, `Added in db` appears in the app and `Fix the gate` changes to `Fix the gate today`. If it does not, pull down on the list: it should appear at once. Write down which one happened.

## Check 4: Airplane mode, two tasks, then back online

1. **Real phone:** open Control Center and turn on Airplane mode. Wi-Fi must be off too.
   **Simulator:** the simulator has no airplane mode. In terminal 1 press Control-C to stop the Since server (leave Metro running in its own terminal).

   You should see: on the phone, the top line changes to `Offline, synced` within a few seconds. (`synced` here means the last sync caught up; it does not count the tasks you add while offline.) In the simulator it stays `Online`, and a `Last error:` line may appear when the next sync fails.

2. Add two tasks, `Offline one` and `Offline two`.

   You should see: both appear in the list at once, even with no network.

3. Turn Airplane mode off (and Wi-Fi back on). Check in the phone's Wi-Fi settings that it joined the same network as the Mac again: a phone that joins another network shows `Online, syncing` and nothing else, because it cannot reach the server. In the simulator, start the server again in terminal 1: `./since serve --config examples/todo/since.json`.

   You should see: the line changes back to `Online`, and within about fifteen seconds it says `synced`.

4. Check the database:

   ```sh
   psql -d todo -c "select title from tasks where title like 'Offline%' order by title"
   ```

   You should see: two rows, `Offline one` and `Offline two`.

## Check 5: Put the app in the background for a minute

1. Add a task `Before background`. Wait until the top line says `synced`.
2. Press the Home button or swipe up to leave the app. In the simulator press Shift, Command and H together.
3. While the app is in the background, add a row in the database:

   ```sh
   psql -d todo -c "INSERT INTO tasks (team_id, title) VALUES ('red', 'Added while away')"
   ```

4. Wait one minute. Open the app again: on an iPhone tap the Expo Go icon (the app is still there); on Android open the recent apps view and tap the app there, because the Expo Go icon opens Expo Go's home page.

   You should see: the top line says `syncing` for a moment and then `synced`, and `Added while away` is in the list within a few seconds. The app did not crash and the list did not go empty.

## Check 6: Force-quit and reopen with no server

This tests that the data lives on the phone. A restart with the whole network off is not possible with Expo Go, because it loads the app from your Mac every time it opens. So you turn off only the Since server, and leave the Mac's Metro running.

1. In terminal 1 press Control-C to stop the Since server. Leave the terminal where `npm start` runs alone.
2. Force-quit the app: swipe up from the bottom and hold, then flick the app away. In the simulator, press Shift, Command and H twice and flick the app up.
3. Open Expo Go (or the simulator's Expo Go) and tap the project in its list, or scan the QR code again.

   You should see: the list shows every task from before, including `Offline one`, `Offline two` and `Added while away`. The top line says `Online, syncing` and stays that way, because the server is down: the app keeps trying quietly and shows a red `Last error:` line only after ten minutes of failures. That is how it works today.

4. Start the server again (`./since serve --config examples/todo/since.json`). Wait up to a minute: the app tries again after a pause that grows while the server is away.

   You should see: the top line says `Online, synced`.

## Fixing problems

| What you see | What to do |
| --- | --- |
| `Last error: The token was refused` | The token is older than an hour or was pasted wrongly. Make a new one (Step 3), paste it in `App.tsx`, save. The app reloads. |
| `Last error: sync request failed: Network request failed` on a phone | The phone cannot reach the Mac. Repeat the Safari check in Step 2. Check `SERVER_URL` is the Mac address, not `localhost`. |
| A red screen with `Unable to resolve module @since-sync/client` | Run `npm run link-client` in `examples/expo-todo`, then press `r` in the Metro terminal. |
| The Camera says "No usable data found" | Expo Go is not installed on the phone. Install it and scan again. |
| On Android the first tap on a task does nothing | The keyboard was open: the first tap closes it, the second ticks the task. |
| The line stays at `Online, syncing` and nothing arrives | The phone cannot reach the server (it is stopped, or the phone is on another Wi-Fi). The app shows an error only after ten minutes. Repeat the Safari check in Step 2. |
| Expo Go cannot load the project | Phone and Mac must be on the same Wi-Fi. Allow Local Network for Expo Go in the phone's Settings. |
| A yellow box with `The server refused a change` | A row was refused. Note the reason shown and report it. |
| The list stays empty and the line says `not synced yet` | The first sync has not finished. Wait a minute, pull down, and look at terminal 1 for `pull` lines. |

## Stop

Press Control-C in the Metro terminal. The server and database stay as they are.

## Tester brief: the Expo app on a phone

### Goal

Check that the client SDK works inside an Expo app on the iOS simulator and on a real phone, and that this page is clear enough to follow alone. Nobody has run it on a phone yet, so every failure is useful. Write down each step that fails, each place the page is unclear, and how long it took.

### What to run

Follow this page from Step 0 to Check 6, in order. You need the working server from [Try it all on one Mac]({% link examples/try-on-mac.md %}) first. Do the simulator, the phone, or both, and say which in the report.

### The checks

1. The first sync shows the two seeded tasks.
2. A task added on the phone reaches the database, and a tick reaches it too.
3. A change made in the database reaches the phone.
4. Airplane mode (or the server stopped, in the simulator): two tasks added offline arrive after reconnecting.
5. The app in the background for a minute comes back and catches up.
6. Force-quit and reopen with the Since server stopped: the data is still there.

### Report back

Copy this template and fill it in.

```
Name:
Date:
Mac hardware and macOS version:
Tools that were already installed / tools you installed:
psql option used (A, B, or already had it):
Total time taken (hours):

Where you ran it (simulator model and iOS version, or phone model and iOS version):
Expo Go or development build:
Server address used in App.tsx:

What worked (check numbers):

The first step that failed, with the exact error text:
- Page and step:
- Command you ran:
- Exact error:

Anything in the docs that was unclear or wrong (page, step or line):
-
-

Optional extras run (SQL Server):

Anything else:
```

{: .note }
Send the report to the owner. Include the terminal output of any failed step, and a screenshot of the app if the top line or the list looked wrong.
