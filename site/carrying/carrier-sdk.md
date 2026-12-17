---
title: The carrier SDK
parent: Peer carrying
nav_order: 2
---

# The carrier SDK

<span class="label label-yellow">In development</span> The logic is written and tested on fakes and on one computer. <strong>It has never run on a real phone.</strong> The radio adapters for iOS and Android are not written.

The carrier SDK is `@since-sync/carrier-sdk`. It finds nearby devices and moves bytes. It holds no tokens, keys, rules or data, and it never talks to the server.

## Install from source

The package is its own repository, `since-sync/carrier-sdk`. It is not on npm, so you build it from source and depend on it by path:

```sh
git clone https://github.com/since-sync/carrier-sdk
cd carrier-sdk
npm ci
npm run build
```

You should see `found 0 vulnerabilities` and a new `dist` folder. In your app's folder run `npm install /path/to/carrier-sdk`. You need Node 22 or later. The client SDK, `@since-sync/client`, is an optional peer dependency: see [Install]({% link client/install.md %}). The tests are in [Taking over peer carrying]({% link carrying/taking-over.md %}).

## What it contains

From the package's README, in the carrier SDK repository:

| Folder | What it holds |
| --- | --- |
| `src/wire/` | The advert, message framing, and packet cutting for Bluetooth. |
| `src/manager/` | `LinkManager`: runs every link, one connection per peer, best link first, with back-off. |
| `src/stream/` | `StreamLink`: a link over any discovery and byte stream. |
| `src/ble/` | `BleLink`: a link over Bluetooth LE, written against the `BleRadio` interface. |
| `src/testing/` | `MemoryLink` and the link test kit. |
| `src/clock.ts` | The `Clock` type that lets tests run without waiting. |

## The links

| Link | Needs a network? | Status |
| --- | --- | --- |
| Bluetooth LE (`BleLink`) | No | Written. The iOS and Android adapters are not. |
| Direct Wi-Fi (`StreamLink`) | No | Adapter not written. |
| Same network (`StreamLink`) | Yes | Works on one computer, in Node. |
| Custom | Up to you | You write a class that implements `Link`. |
| Memory (`MemoryLink`) | None | Tests only. |

The README says the only link you can run for real today is the same-network link on a computer, in Node.

## Permissions, if you build an app

The README lists these for the app. Show the sample sentence before you ask for each permission.

**iOS (`Info.plist`)**

| Key | Sample sentence |
| --- | --- |
| `NSBluetoothAlwaysUsageDescription` | "Uses Bluetooth to share your work with nearby devices when there is no network." |
| `NSLocalNetworkUsageDescription` | "Finds nearby devices on your Wi-Fi so your work can sync between them without the internet." |
| `NSBonjourServices` | No sentence: this key is a list. Add the single entry `_since-carry._tcp`. |

**Android (`AndroidManifest.xml`)**

| Permission | Sample sentence |
| --- | --- |
| `BLUETOOTH_SCAN` | "Looks for nearby devices running this app so your work can sync without the internet." |
| `BLUETOOTH_ADVERTISE` | "Lets nearby devices running this app find this phone." |
| `BLUETOOTH_CONNECT` | "Connects to nearby devices to send and receive your work." |
| `NEARBY_WIFI_DEVICES` | "Connects directly to nearby devices over Wi-Fi to move larger amounts of work quickly." |

Location is needed on Android 11 and older only. The README says to scope it with `android:maxSdkVersion="30"`.

## The link contract

The core and any link agree on a small contract. The contract is `src/link.ts` on the `main` branch of since-js. The carrier SDK has its own copy in `src/contract.ts`. Its commit message says the contract was copied from the core.

## Known gaps

- `client.useLinks(carrierLinks())` does not exist yet. The README says so.
- Radio adapters for iOS and Android are not written.
- Nothing has been tried on a real phone.
