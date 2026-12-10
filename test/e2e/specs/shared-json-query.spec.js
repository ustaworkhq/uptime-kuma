import { expect, test } from "../fixtures";
import { login, restoreSqliteSnapshot } from "../util-test";

const serverUrl = require("../../../playwright.config.js").url;

test.beforeEach(async ({ page }) => {
    await restoreSqliteSnapshot(page);
});

/**
 * Save the open monitor form and return the new monitor id
 * @param {import("@playwright/test").Page} page Page
 * @returns {Promise<string>} Monitor id from the details page URL
 */
async function saveMonitor(page) {
    await page.getByTestId("save-button").click();
    await page.waitForURL("/dashboard/*");
    return page.url().split("/").pop();
}

/**
 * Create a Json Query (shared response) monitor on the given source
 * @param {import("@playwright/test").Page} page Page
 * @param {string} name Monitor name
 * @param {string} sourceName Name of the source monitor
 * @param {string} expectedValue Value the "type" field must equal
 * @returns {Promise<string>} Monitor id
 */
async function createDependent(page, name, sourceName, expectedValue) {
    await page.goto("./add");
    await page.getByTestId("monitor-type-select").selectOption("json-query-shared");
    await page.getByTestId("friendly-name-input").fill(name);
    await page.getByTestId("shared-source-monitor-select").selectOption({ label: sourceName });
    await page.locator("#jsonPath").fill("type");
    await page.locator("#json_path_operator").selectOption("==");
    await page.locator("#expectedValue").fill(expectedValue);
    return saveMonitor(page);
}

test.describe("Json Query (shared response) monitor", () => {
    test("evaluates several queries against one source response", async ({ page }) => {
        // The source fetches a JSON endpoint of the server under test: {"type":"entryPage",...}
        const sourceName = "Shared Source";
        await page.goto("./add");
        await login(page);
        await page.getByTestId("monitor-type-select").selectOption("http");
        await page.getByTestId("friendly-name-input").fill(sourceName);
        await page.getByTestId("url-input").fill(`${serverUrl}/api/entry-page`);
        const sourceId = await saveMonitor(page);
        await expect(page.getByTestId("monitor-status")).toHaveText("up", { ignoreCase: true, timeout: 30000 });

        const passingId = await createDependent(page, "Entry Page Type", sourceName, "entryPage");
        await expect(page.locator(".url")).toContainText(sourceName);
        const failingId = await createDependent(page, "Status Page Type", sourceName, "statusPageMatchedDomain");

        // Deleting the source warns that both dependents rely on it
        await page.goto(`./dashboard/${sourceId}`);
        await page.getByRole("button", { name: "Delete" }).click();
        await expect(page.locator(".modal.show")).toContainText(
            "2 Json Query (shared response) monitors read this monitor's response"
        );
        await page.locator(".modal.show").getByRole("button", { name: "No", exact: true }).click();
        await expect(page.locator(".modal.show")).toHaveCount(0);

        // Dependents make no request of their own: pause and resume the source to run one cycle now
        await page.getByRole("button", { name: "Pause" }).click();
        await page.locator(".modal.show").getByRole("button", { name: "Yes", exact: true }).click();
        await page.getByRole("button", { name: "Resume" }).click();
        await expect(page.getByRole("button", { name: "Pause" })).toBeVisible();

        await page.goto(`./dashboard/${passingId}`);
        await expect(page.getByTestId("monitor-status")).toHaveText("up", { ignoreCase: true, timeout: 30000 });

        await page.goto(`./dashboard/${failingId}`);
        await expect(page.getByTestId("monitor-status")).toHaveText("down", { ignoreCase: true, timeout: 30000 });

        // The edit form shows the saved source
        await page.goto(`./edit/${passingId}`);
        await expect(page.getByTestId("shared-source-monitor-select")).toHaveValue(sourceId);
        await expect(page.locator("#jsonPath")).toHaveValue("type");
        // The interval comes from the source and cannot be edited here
        await expect(page.locator("#interval")).toHaveCount(0);
        await expect(page.getByText("Check every 60 seconds")).toBeVisible();
    });
});
