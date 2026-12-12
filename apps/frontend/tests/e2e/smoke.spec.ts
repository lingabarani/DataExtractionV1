import { expect, test } from "@playwright/test";

test.describe("Phase 6 Foundation Shell", () => {
  test("home overview renders live API & database readiness and navigates all routes", async ({
    page,
  }) => {
    const pageErrors: string[] = [];
    page.on("pageerror", (err) => pageErrors.push(err.message));

    await page.goto("/");
    await expect(
      page.getByRole("heading", {
        name: "DataExtraction B2B Platform",
        exact: true,
      }),
    ).toBeVisible();

    // When FastAPI is running alongside Next.js, verify live connectivity cards settle cleanly
    await expect(page.getByText("Online", { exact: true })).toBeVisible({
      timeout: 10000,
    });
    await expect(page.getByText("READY", { exact: true })).toBeVisible({
      timeout: 10000,
    });
    await expect(page.getByText("United States", { exact: true })).toBeVisible();
    await expect(page.getByText("Mexico", { exact: true })).toBeVisible();

    // Navigate to Source Registry
    await page
      .getByRole("link", { name: "Source Registry", exact: true })
      .click();
    await expect(page).toHaveURL(/\/sources$/);
    await expect(
      page.getByRole("heading", { name: "Source Registry", exact: true }),
    ).toBeVisible();
    await expect(page.getByText(/\d+ sources? registered/)).toBeVisible({
      timeout: 10000,
    });

    // Navigate to Pipelines
    await page.getByRole("link", { name: "Pipelines", exact: true }).click();
    await expect(page).toHaveURL(/\/pipelines$/);
    await expect(
      page.getByRole("heading", { name: "Pipelines & Stages", exact: true }),
    ).toBeVisible();
    await expect(page.getByText("Stage 1", { exact: true })).toBeVisible();
    await expect(page.getByText("Stage 7", { exact: true })).toBeVisible();

    // Navigate to System Health
    await page
      .getByRole("link", { name: "System Health", exact: true })
      .click();
    await expect(page).toHaveURL(/\/system$/);
    await expect(
      page.getByRole("heading", {
        name: "System & Dependency Health",
        exact: true,
      }),
    ).toBeVisible();
    await expect(page.getByText("READY", { exact: true })).toBeVisible({
      timeout: 10000,
    });
    await expect(page.getByText("postgres", { exact: true })).toBeVisible({
      timeout: 10000,
    });
    await expect(page.getByText("redis", { exact: true })).toBeVisible({
      timeout: 10000,
    });
    await expect(page.getByText("UP", { exact: true }).first()).toBeVisible({
      timeout: 10000,
    });

    // Navigate Stage 1 Google Maps dashboard & Stage 7 views
    await page
      .getByRole("link", { name: "Google Maps Stage 1", exact: true })
      .click();
    await expect(page).toHaveURL(/\/google-maps$/);
    await expect(
      page.getByRole("heading", { name: "Google Maps Stage 1", exact: true }),
    ).toBeVisible();

    await page
      .getByRole("link", { name: "Company Search", exact: true })
      .click();
    await expect(page).toHaveURL(/\/companies$/);
    await expect(
      page.getByRole("heading", { name: "Company Search", exact: true }),
    ).toBeVisible();

    await page
      .getByRole("link", { name: "Leads & Exports", exact: true })
      .click();
    await expect(page).toHaveURL(/\/leads$/);
    await expect(
      page.getByRole("heading", { name: "Leads & Exports", exact: true }),
    ).toBeVisible();

    await page
      .getByRole("link", { name: "AI Chat & Live Query", exact: true })
      .click();
    await expect(page).toHaveURL(/\/assistant$/);
    await expect(
      page.getByRole("heading", { name: "AI Chat & Live Query", exact: true }),
    ).toBeVisible();

    await page
      .getByRole("link", { name: "Freshness & Ops", exact: true })
      .click();
    await expect(page).toHaveURL(/\/admin$/);
    await expect(
      page.getByRole("heading", { name: "Freshness & Ops", exact: true }),
    ).toBeVisible();

    expect(pageErrors).toEqual([]);
  });
});
