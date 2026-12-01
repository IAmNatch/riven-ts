import { HttpResponse, http } from "msw";
import { expect } from "vitest";

import { it } from "./stremthru.test-context.ts";

it("gives files at the torrent root a path built from their name", async ({
  dataSourceMap,
  server,
  plugin,
  settings,
  logger,
}) => {
  server.use(
    http.post("**/v0/store/torz", () =>
      HttpResponse.json({
        data: {
          id: "premiumize:cached:magnet:abc",
          status: "downloaded",
          files: [
            {
              link: "https://example.com/root.mkv",
              name: "Show.S01E02.1080p.mkv",
              path: "",
              size: 100,
            },
            {
              link: "https://example.com/nested.mkv",
              name: "Show.S01E03.1080p.mkv",
              path: "/Show.S01/Show.S01E03.1080p.mkv",
              size: 100,
            },
          ],
        },
      }),
    ),
  );

  const downloadRequestedHook =
    plugin.hooks["riven.media-item.download.requested"];

  expect.assert(downloadRequestedHook);

  const response = await downloadRequestedHook({
    dataSources: dataSourceMap,
    event: { infoHash: "abc", provider: "premiumize" },
    logger,
    settings,
  });

  expect(response).toMatchObject({
    success: true,
    data: {
      files: [
        { path: "/Show.S01E02.1080p.mkv" },
        { path: "/Show.S01/Show.S01E03.1080p.mkv" },
      ],
    },
  });
});

it("gives cached files at the torrent root a path built from their name", async ({
  dataSourceMap,
  server,
  plugin,
  settings,
  logger,
}) => {
  server.use(
    http.get("**/v0/store/torz/check", () =>
      HttpResponse.json({
        data: {
          items: [
            {
              hash: "4ab781c1e1dd3d683b84835801eabb9058f8625c",
              status: "cached",
              files: [{ name: "Show.S01E02.1080p.mkv", path: "", size: 100 }],
            },
          ],
        },
      }),
    ),
  );

  const cacheCheckHook =
    plugin.hooks["riven.media-item.download.cache-check-requested"];

  expect.assert(cacheCheckHook);

  const response = await cacheCheckHook({
    dataSources: dataSourceMap,
    event: {
      infoHashes: ["4ab781c1e1dd3d683b84835801eabb9058f8625c"],
      provider: "premiumize",
    },
    logger,
    settings,
  });

  expect(response).toMatchObject({
    "4ab781c1e1dd3d683b84835801eabb9058f8625c": [
      { path: "/Show.S01E02.1080p.mkv" },
    ],
  });
});
