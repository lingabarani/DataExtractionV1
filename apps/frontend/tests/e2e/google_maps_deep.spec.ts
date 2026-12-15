import { expect, test } from "@playwright/test";

test.describe("Google Maps Stage 1 Deep Extraction Dashboard", () => {
  test("displays deep extraction counters and expands 12-section business detail view", async ({
    page,
  }) => {
    const sampleBusinessId = "11111111-1111-1111-1111-111111111111";

    await page.route("**/api/v1/google-maps/storage*", async (route) => {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          total_businesses: 1,
          countries: [
            {
              country_code: "US",
              country_name: "USA",
              business_count: 1,
              states: [
                {
                  state_code: "TX",
                  state_name: "Texas",
                  business_count: 1,
                  categories: [
                    {
                      category_id: "CAT010",
                      category_name: "Manufacturing",
                      business_count: 1,
                    },
                  ],
                },
              ],
            },
          ],
          records: [
            {
              id: sampleBusinessId,
              run_id: "run-pw-deep",
              country_code: "US",
              state_code: "TX",
              state_name: "Texas",
              category_id: "CAT010",
              category_name: "Manufacturing",
              subcategory_id: "manufacturing",
              subcategory_name: "Manufacturing",
              place_id: "gmaps_us_tx_001",
              business_name: "Lone Star Precision Manufacturing LLC",
              primary_category: "Machine Shop",
              address: "1420 Industrial Blvd, Austin, TX 78745, USA",
              city: "Austin",
              phone: "+1-512-555-0141",
              website: "https://lonestarprecision.example.com",
              rating: 4.7,
              review_count: 3,
              services: ["5-Axis CNC Milling", "CMM Quality Inspection"],
              detail_extraction_status: "partial",
              completeness_percent: 80,
              csv_export_status: "completed",
              csv_exported_sections: ["businesses", "business_details", "reviews", "services", "attributes", "media"],
              reviews_collected: 3,
              services_collected: 2,
              photos_indexed: 2,
              collected_at: "2026-12-12T00:00:00Z",
            },
          ],
          deep_counters: {
            businesses_discovered: 1,
            businesses_with_details: 1,
            businesses_partially_extracted: 1,
            businesses_fully_extracted: 0,
            reviews_collected: 3,
            services_collected: 2,
            photos_indexed: 2,
            failed_extraction_tasks: 0,
            blocked_requests: 0,
            csv_exports_completed: 1,
          },
        }),
      });
    });

    await page.route(
      `**/api/v1/google-maps/businesses/${sampleBusinessId}`,
      async (route) => {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            id: sampleBusinessId,
            run_id: "run-pw-deep",
            country_code: "US",
            state_code: "TX",
            state_name: "Texas",
            category_id: "CAT010",
            category_name: "Manufacturing",
            subcategory_id: "manufacturing",
            subcategory_name: "Manufacturing",
            place_id: "gmaps_us_tx_001",
            cid: "100001",
            ftid: null,
            business_name: "Lone Star Precision Manufacturing LLC",
            primary_category: "Machine Shop",
            additional_categories: ["CNC Machining Service"],
            description: "ISO 9001 certified CNC precision machining.",
            business_type: "Industrial Manufacturer",
            business_status: "OPERATIONAL",
            establishment_info: null,
            listing_url: "https://maps.google.com/?cid=100001",
            address: "1420 Industrial Blvd, Austin, TX 78745, USA",
            street_address: "1420 Industrial Blvd",
            street_number: "1420",
            street_name: "Industrial Blvd",
            city: "Austin",
            county_district: "Travis County",
            postal_code: "78745",
            latitude: 30.2241,
            longitude: -97.7689,
            location_map_url: null,
            plus_code: "66F4+JC Austin, Texas",
            branch_info: null,
            phone: "+1-512-555-0141",
            additional_phones: [],
            international_phone: "+1 512-555-0141",
            website: "https://lonestarprecision.example.com",
            appointment_url: null,
            booking_url: null,
            contact_url: "https://lonestarprecision.example.com/rfq",
            emails: [],
            opening_hours: { days: { Monday: [{ opens: "07:00", closes: "18:00" }] } },
            timezone: "America/Chicago",
            is_open_now: true,
            temporarily_closed: false,
            permanently_closed: false,
            special_hours: [],
            holiday_hours: [],
            price_info: null,
            rating: 4.7,
            review_count: 3,
            rating_distribution: { "5": 2, "4": 1 },
            popular_times: null,
            live_busyness: null,
            questions_answers: [],
            highlights: ["ISO 9001:2015 Certified"],
            announcements: [],
            related_businesses: [],
            detail_extraction_status: "partial",
            completeness_percent: 80,
            section_statuses: { business_details: "completed", reviews: "completed" },
            extraction_metrics: { reviews_collected: 3 },
            raw_observation_id: "22222222-2222-2222-2222-222222222222",
            detail_raw_observation_id: "33333333-3333-3333-3333-333333333333",
            collected_at: "2026-12-12T00:00:00Z",
            extracted_at: "2026-12-12T00:01:00Z",
            reviews: [
              {
                id: "rev-1",
                review_id: "rev_tx001_01",
                reviewer_name: "R. Alvarez",
                reviewer_profile_url: null,
                reviewer_profile_id: null,
                review_text: "Delivered 500 titanium brackets ahead of schedule.",
                star_rating: 5,
                published_at: "2026-11-10T15:00:00Z",
                relative_time: "1 month ago",
                review_language: "en",
                reviewer_photos: [],
                likes_count: 4,
                owner_response: "Appreciate our ongoing aerospace partnership!",
                owner_response_date: null,
                review_url: null,
                page_number: 1,
              },
            ],
            services: [
              {
                id: "svc-1",
                service_name: "5-Axis CNC Milling",
                service_description: "Tight tolerance production runs",
                service_category: "Machining",
                price_info: null,
                service_url: null,
                booking_info: null,
              },
            ],
            products: [],
            attributes: [
              {
                id: "attr-1",
                attribute_group: "Parking",
                attribute_key: "Free on-site parking",
                attribute_value: "True",
              },
            ],
            media: [
              {
                id: "med-1",
                photo_id: "tx001_ext_1",
                photo_url: "https://lonestarprecision.example.com/media/facility.jpg",
                photo_category: "exterior",
                description: "Austin fabrication plant",
                source_name: "google_maps_places",
              },
            ],
            section_checkpoints: [
              {
                section_name: "reviews",
                status: "completed",
                available_records: 3,
                collected_records: 3,
                pages_processed: 2,
                failed_pages: 0,
                next_cursor_token: null,
                retry_count: 0,
                last_error: null,
                last_collected_at: "2026-12-12T00:01:00Z",
              },
            ],
            provenance: [
              {
                field_name: "business_name",
                source_key: "google_maps_places",
                observation_id: "33333333-3333-3333-3333-333333333333",
                extraction_version: "gmaps_detail_v1",
                confidence: 1,
                observed_at: "2026-12-12T00:01:00Z",
              },
            ],
          }),
        });
      },
    );

    await page.goto("/google-maps");
    await expect(
      page.getByRole("heading", { name: "Google Maps Stage 1", exact: true }),
    ).toBeVisible();
    await expect(page.getByText("80%")).toBeVisible();
    await expect(page.getByText("Lone Star Precision Manufacturing LLC")).toBeVisible();

    await page.getByRole("button", { name: /Lone Star Precision Manufacturing LLC/ }).click();
    await expect(page.getByText("1. Basic Information")).toBeVisible();
    await expect(page.getByText("6. Customer Reviews (1)")).toBeVisible();
    await expect(page.getByText("Delivered 500 titanium brackets ahead of schedule.")).toBeVisible();
    await expect(page.getByText("12. Extraction History")).toBeVisible();
    await expect(page.getByText("CSV: completed")).toBeVisible();
  });

  test("uploads custom taxonomy and starts unified Stage 1 job", async ({ page }) => {
    await page.route("**/api/v1/google-maps/storage*", async (route) => {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          total_businesses: 0,
          countries: [],
          records: [],
          deep_counters: {
            businesses_discovered: 0,
            businesses_with_details: 0,
            businesses_partially_extracted: 0,
            businesses_fully_extracted: 0,
            reviews_collected: 0,
            services_collected: 0,
            photos_indexed: 0,
            failed_extraction_tasks: 0,
            blocked_requests: 0,
            csv_exports_completed: 0,
          },
        }),
      });
    });

    await page.route("**/api/v1/google-maps/taxonomy/upload", async (route) => {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          version_id: "44444444-4444-4444-4444-444444444444",
          version_label: "v3-custom",
          file_sha256: "abc123",
          already_imported: false,
          total_rows: 10,
          main_categories_count: 2,
          general_rows_count: 2,
          subcategory_rows_count: 8,
          level3_rows_count: 0,
          active_rows_count: 10,
          inactive_rows_count: 0,
          warnings: [],
        }),
      });
    });

    const capturedRunBodies: Array<Record<string, unknown>> = [];
    await page.route("**/api/v1/google-maps/runs", async (route) => {
      capturedRunBodies.push(JSON.parse(route.request().postData() || "{}") as Record<string, unknown>);
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          run_id: "gmaps-stage1-ui01",
          workflow_id: "stage-1-discovery-gmaps-stage1-ui01",
          task_queue: "dex-stage-1-discovery",
          status: "started",
          taxonomy_version_id: "44444444-4444-4444-4444-444444444444",
          message: "Stage 1 Google Maps workflow started on dex-stage-1-discovery",
        }),
      });
    });

    await page.goto("/google-maps");
    await page.getByLabel("Taxonomy CSV or ZIP file").setInputFiles({
      name: "custom_taxonomy.csv",
      mimeType: "text/csv",
      buffer: Buffer.from("Category ID,Category Name\nCAT001,Hospitals\n"),
    });
    await page.getByRole("button", { name: "Upload & Activate Taxonomy" }).click();
    await expect(page.getByText("Active: v3-custom (2 main cats / 10 rows)")).toBeVisible();

    await page.getByLabel("Country Sequence").fill("US");
    await page.getByLabel("State Codes").fill("RI");
    await page.getByLabel("Max Businesses").fill("25");
    await page.getByRole("button", { name: "Start Stage 1 Job" }).click();

    await expect(page.getByText(/Started gmaps-stage1-ui01/)).toBeVisible();
    await expect(page.getByPlaceholder("Enter Stage 1 run_id...")).toHaveValue("gmaps-stage1-ui01");
    expect(capturedRunBodies).toHaveLength(1);
    expect(capturedRunBodies[0].taxonomy_version_id).toBe("44444444-4444-4444-4444-444444444444");
    expect(capturedRunBodies[0].max_businesses).toBe(25);
  });
});
