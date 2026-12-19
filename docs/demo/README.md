# Quick start animation

`quick-start.gif` is the animation at the top of the main README. It plays the
README's quick start: `spirit migrate` adds an index to a table with a million
rows, then `spirit diff` turns an edited `CREATE TABLE` file into a statement
that `migrate` runs.

Every line of output in it comes from a real run of those commands against
MySQL 8.4 in Docker, set up as the quick start describes. The animation shows
selected lines and shortens the waits. `quick-start.html` holds the commands,
the output, and the timing; `render.cjs` turns it into the GIF.

## Regenerate

When the commands or Spirit's output change, run the quick start again, copy
the new lines into `quick-start.html`, and render:

```bash
node docs/demo/render.cjs
```

The renderer needs Node, [Playwright](https://playwright.dev/) (set
`NODE_PATH` to use an existing install), Chrome or Playwright's Chromium
(set `CHROME` to a browser executable to pick one), and ImageMagick's `magick`.
It prints the GIF's length, frame count, and size. Check a frame from each of
the three scenes before committing.
