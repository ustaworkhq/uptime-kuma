import { expect, test } from "../fixtures";
import { login, restoreSqliteSnapshot, screenshot } from "../util-test";

/**
 * Create a shared JSON Query monitor through the add form
 * @param {import("@playwright/test").Page} page Page
 * @param {string} name Monitor name
 * @param {string} sourceName Name of the source monitor
 * @param {string} jsonPath JSON Query expression
 * @param {string} expectedValue Expected value
 * @returns {Promise<void>}
 */
async function addDependent(page, name, sourceName, jsonPath, expectedValue) {
    await page.goto("./add");
    await page.getByTestId("monitor-type-select").selectOption("json-query-shared");
    await page.getByTestId("friendly-name-input").fill(name);
    await page.locator("#sourceMonitor").selectOption({ label: sourceName });
    await page.locator("#jsonPath").fill(jsonPath);
    await page.locator("#json_path_operator").selectOption("==");
    await page.locator("#expectedValue").fill(expectedValue);
    await page.getByTestId("save-button").click();
    await page.waitForURL(/\/dashboard\/\d+/);
}

test.describe("Shared JSON Query monitor", () => {
    test.beforeEach(async ({ page }) => {
        await restoreSqliteSnapshot(page);
    });

    test("creates and edits dependents of one source and warns before the source is deleted", async ({
        page,
    }, testInfo) => {
        const sourceName = "Shared Source";

        await page.goto("./add");
        await login(page);
        await page.getByTestId("monitor-type-select").selectOption("http");
        await page.getByTestId("friendly-name-input").fill(sourceName);
        await page.getByTestId("url-input").fill("https://example.com");
        await page.locator("#interval").fill("90");
        await page.getByTestId("save-button").click();
        await page.waitForURL(/\/dashboard\/\d+/);
        const sourceId = page.url().split("/").pop();

        // The form takes the interval from the source and hides the request settings
        await page.goto("./add");
        await page.getByTestId("monitor-type-select").selectOption("json-query-shared");
        await page.locator("#sourceMonitor").selectOption({ label: sourceName });
        await expect(page.locator("#interval")).toHaveValue("90");
        await expect(page.locator("#interval")).toHaveAttribute("readonly", "");
        await expect(page.getByTestId("url-input")).toHaveCount(0);
        await page.locator("#maxRetries").fill("2");
        await expect(page.locator("#retry-interval")).toHaveCount(0);
        await screenshot(testInfo, page);

        await addDependent(page, "Database Check", sourceName, "db", "up");
        const databaseId = page.url().split("/").pop();
        await expect(page.locator(".url a.source-monitor")).toHaveAttribute("href", `/dashboard/${sourceId}`);
        await expect(page.locator(".url")).toContainText("db");

        await addDependent(page, "Cache Check", sourceName, "cache", "up");

        // Each dependent keeps its own settings
        await page.goto("./edit/" + databaseId);
        await expect(page.locator("#sourceMonitor option:checked")).toHaveText(sourceName);
        await expect(page.locator("#jsonPath")).toHaveValue("db");
        await page.locator("#expectedValue").fill("ok");
        await page.getByTestId("save-button").click();
        await expect(page.locator(".Vue-Toastification__toast").first()).toContainText("Saved");

        await page.goto("./dashboard/" + databaseId);
        await expect(page.locator(".url")).toContainText("ok");

        // The source link opens the source, whose delete dialog counts both dependents
        await page.locator(".url a.source-monitor").click();
        await page.waitForURL(`/dashboard/${sourceId}`);
        await page.getByRole("button", { name: "Delete" }).click();
        await expect(page.locator(".modal.show")).toContainText(
            "2 monitors use this monitor as their source and will go DOWN."
        );
        await screenshot(testInfo, page);
    });
});
