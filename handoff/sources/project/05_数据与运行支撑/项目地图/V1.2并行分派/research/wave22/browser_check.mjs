const fs = await import("node:fs/promises");
const root = "/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/research/wave22";
const profileRoot = "/Users/LOCAL_USER/Library/Application Support/Citro Labs/ego lite";
const config = JSON.parse(await fs.readFile(profileRoot + "/Local State", "utf8"));
const directory = "Profile 10";
const email = "contact.invalid";
if (config.profile.info_cache[directory].user_name !== email) throw new Error("Browser account binding unverified");
const verify = JSON.parse(await fs.readFile(root+"/run_004/verification.json", "utf8"));
const listen = await fs.readFile(root+"/browser_service.stdout", "utf8");
const origin = /http:\/\/127\.0\.0\.1:\d+/.exec(listen)[0];
const history = "2024-12-11T11:56:00Z";

const space = await taskSpace("Macy’s Wave 22 verified readback", {profileId:directory});
const page = space.page("p1");
console.log({spaceId:space.spaceId,page:page.label});
await page.goto("chrome://version/");
const actualProfile = await page.evaluate(()=>document.querySelector("#profile_path")?.textContent);
if (actualProfile !== profileRoot+"/"+directory) throw new Error("Live browser selected another profile");
const report = {browser:"Ego Chromium", profileDirectory:directory, actualProfile, intendedAccountMatches:true,
                spaceId:space.spaceId, origin, observed:[]};
const add = (name, value) => {
    if (!value) throw new Error("Browser verification failed: "+name);
    report.observed.push(name);
};
await page.goto(origin + "/apps/web/#research");
await page.waitForSelector('a[href="/apps/web/opportunities"]');
await page.click('a[href="/apps/web/opportunities"]',{label:"打开机会研究列表"});
const link = 'main a[href*="/apps/web/opportunities/macys-short_term?"]';
await page.waitForSelector(link);
await page.click(link,{label:"打开短期判断卡"});
await page.waitForSelector('form[aria-label="按时点查看版本"]');

async function observe() {
    return await page.evaluate(()=>{
        const view = document.querySelector("main");
        return {
            heading:view.querySelector("h1")?.textContent,
            text:view.innerText,
            cardId:view.querySelector(".facts code")?.textContent,
            timeline:view.querySelectorAll(".timeline li").length,
            displayedTimes:[...view.querySelectorAll(".facts time")].map(el=>el.getAttribute("datetime")),
        };
    });
}
async function useCutoffs(asOf, known) {
    await page.fill('input[name="as_of"]',asOf);
    await page.fill('input[name="known_as_of"]',known);
    await page.click('button[type="submit"]',{label:"按两时点查看版本"});
    await page.waitForURL(url=>url.searchParams.get("as_of")===asOf && url.searchParams.get("known_as_of")===known);
    return await observe();
}

const now = await observe();
add("ordinary Portal navigation opens Macy’s current short-term card", now.cardId === verify.supplement_card_id && now.timeline === 4);
add("current card renders sources and retained lack of eligibility",
    ["0.03 美元","0.04 美元","0.07 美元","0.05 美元","06:58:21","证据不足","本版未设买入条件"].every(x=>now.text.includes(x)));
const before = verify.http_requests.find(row=>{
    const q = new URL(row.path,origin).searchParams;
    return row.path.startsWith("/api/opportunities/macys-short_term?") && row.status===200
           && q.get("as_of")===verify.decision_at && q.get("known_as_of")<verify.received_at;
});
const quarantine = new URL(before.path,origin).searchParams.get("known_as_of");
const old = await useCutoffs(verify.decision_at,quarantine);
add("one microsecond before actual receipt, only prior current card is shown",
    old.cardId === verify.previous_card_id && old.timeline===3 && !old.text.includes("公告前的公开转载"));

const historic = await useCutoffs(history,verify.received_at);
add("2024 original card still visible at later Portal clock",
    historic.cardId===verify.historical_card_id && !historic.text.includes("Earnings Whisper") && historic.text.includes("证据不足"));
await page.screenshot({path:root+"/browser_historical.png",fullPage:true});

const exact = await useCutoffs(verify.decision_at,verify.received_at);
add("receipt and decision exact boundaries show new version with their original values",
    exact.cardId === verify.supplement_card_id && exact.displayedTimes.includes(verify.received_at)
    && exact.displayedTimes.includes(verify.decision_at) && exact.text.includes("公开分发秒未知"));
await page.reload();
const reopened = await observe();
add("reload preserves the exact-cutoff supplement", reopened.cardId===exact.cardId && reopened.text===exact.text);
await page.screenshot({path:root+"/browser_supplement.png",fullPage:true});
report.status = "PASS";
report.versions = {beforeFirstReceipt:old.cardId,historical:historic.cardId,current:reopened.cardId,
                   historicalCutoff:history,portalCutoffAtFirst:verify.received_at,portalCutoffImmediatelyBefore:quarantine};
report.finalUrl = await page.url();
await fs.writeFile(root+"/browser_receipt.json",JSON.stringify(report,null,2)+"\n");
console.log(JSON.stringify(report));
