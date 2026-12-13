const {chromium}=require('playwright-core');
(async()=>{
 const browser=await chromium.launch({executablePath:'/opt/google/chrome/chrome',chromiumSandbox:true,args:['--disable-dev-shm-usage','--disable-gpu']});
 try{
 const page=await browser.newPage({viewport:{width:1840,height:1140}});
 await page.goto('http://127.0.0.1:'+(process.env.PORT || 18501));
 const name=process.argv[2];
 await page.getByText('Streaming replay',{exact:true}).first().waitFor();
 if(name.startsWith('archive'))await page.getByText('Historical burst examples',{exact:true}).first().click();
 if(name.startsWith('stream'))await page.getByText('Streaming replay',{exact:true}).first().click();
 await page.waitForTimeout(3500);
 const body=await page.locator('body').innerText();
 require('fs').writeFileSync(name+'.txt',body);
 console.log(body.slice(-700));
 await page.screenshot({path:name+'.png'});
 if(await page.locator('[data-testid="stException"]').count())throw Error('UI error');
 }finally{await browser.close()}
})();
