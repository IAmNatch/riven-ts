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
