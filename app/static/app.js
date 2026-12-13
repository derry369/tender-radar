const $ = s => document.querySelector(s);
let loadedProfileId = "";
let authMode = "login";
const money = (v,c) => v == null ? "Value not stated" : new Intl.NumberFormat("en-GB",{style:"currency",currency:c||"GBP",maximumFractionDigits:0}).format(Number(v));
function selectedServices(){return [...document.querySelectorAll('input[name="service"]:checked')].map(x=>x.value).join(",")}
function params(){const p=new URLSearchParams({services:selectedServices(),keywords:$("#keywords").value,location:$("#location").value,geography:$("#geography").value,buyer_geography:$("#buyer-geography").value,days:$("#days").value});return p}
function esc(s){return String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]))}
function labelLocation(x){return ({london:"Confirmed London delivery",outside_london:"Confirmed outside London",unknown:"Location unknown"})[x]||"Location unknown"}
function labelBuyerGeography(x){return ({london:"London",outside_london:"Outside London",unknown:"Location unknown"})[x]||"Location unknown"}
function labelMatch(x){return ({exact_service_match:"Exact service match",cpv_supported_match:"CPV-supported match",cpv_only_match:"CPV-only match",broad_keyword_match:"Broad keyword match"})[x]||"Unclassified match"}
function render(data){
 $("#count").textContent=data.count;
 $("#updated").textContent=new Date(data.retrieved_at).toLocaleTimeString("en-GB",{hour:"2-digit",minute:"2-digit"});
 $("#status").textContent=`${data.count} matching notices · ${data.source}`;
 $("#coverage").textContent=data.coverage_note+" Search terms: "+(data.terms_used||[]).join(", ")+".";
 $("#csv").href="/api/export.csv?"+params().toString();
 const cards=$("#cards");
 if(!data.results.length){cards.innerHTML='<div class="empty"><div class="empty-icon">⌕</div><h3>No matching notices found.</h3><p>Try a wider date range, fewer keywords or more service categories.</p></div>';return}
 cards.innerHTML=data.results.map(x=>`<article class="card">
  <div class="card-top"><div><h3><a href="${esc(x.url)}" target="_blank" rel="noopener">${esc(x.title)}</a></h3><div class="buyer">Buyer: ${esc(x.buyer)}${x.buyer_location?` · Buyer location: ${esc(x.buyer_location)} (${esc(x.buyer_location_source.replaceAll("_"," "))})`:" · Buyer location unknown"}</div><div class="buyer">Buyer geography: ${esc(labelBuyerGeography(x.buyer_location_class))}</div></div><span class="pill ${x.suitability_band==="investigate"?"pill-exact":x.suitability_band==="review"?"pill-broad":"pill-low"}">${esc(x.suitability_band.replace("_"," "))} · ${x.suitability_score}/100</span></div>
  <div class="details"><span class="pill score-note">${esc(x.suitability_score_label)}</span></div>
  <div class="details"><span class="pill ${x.match_strength==="exact_service_match"?"pill-exact":"pill-broad"}">${esc(labelMatch(x.match_strength))}</span></div>
  ${x.source_links?.length>1?`<div class="flags duplicate-flag">Possible duplicate · ${esc(x.duplicate_match_method.replaceAll("_"," "))} (${esc(x.duplicate_match_strength)}) · Listed by ${x.source_links.map(v=>`<a href="${esc(v.url)}" target="_blank" rel="noopener">${esc(v.source)}</a>`).join(" and ")}</div>`:""}
  <div class="details"><span>Published <b>${esc(x.published||"Not stated")}</b></span><span>Deadline <b>${esc(x.deadline_status==="confirmed"?x.deadline:"Unknown")}</b></span><span><b>${esc(money(x.value,x.currency))}</b></span></div>
  <div class="details"><span>Delivery: <b>${esc(labelLocation(x.location_class))}</b></span>${x.location?`<span>Delivery details: <b>${esc(x.location)}</b></span>`:""}</div>
  ${x.cpv_matches?.length?`<div class="details">CPV supporting evidence: <b>${x.cpv_matches.map(esc).join(", ")}</b> · Not proof of scope or eligibility</div>`:""}
  ${x.cpv_broad_evidence?.length?`<div class="flags">Broad CPV classification: ${x.cpv_broad_evidence.map(v=>`${esc(v.code)} — ${esc(v.classification)}`).join(" · ")}. Not a service-specific match.</div>`:""}
  <div class="flags suitability-reasons">Why this rank: ${x.suitability_reasons.map(esc).join(" · ")}</div>
  ${x.missing_fields?.length?`<div class="flags">Missing from notice: ${x.missing_fields.map(esc).join(" · ")}</div>`:""}
  ${x.is_framework?`<div class="flags framework">Framework opportunity · ${x.framework_scope_status==="service_in_scope_evidence"?"service terms appear in title or description; confirm the lots and scope in the notice":"service scope not verified from title or description; check lots and eligibility before treating this as suitable"}</div>`:""}
  ${x.incidental_matches?.length?`<div class="flags">Broad matches: ${x.incidental_matches.map(esc).join(", ")} (may be incidental)</div>`:""}
  ${x.description?`<p class="desc">${esc(x.description.slice(0,260))}${x.description.length>260?"…":""}</p>`:""}
 </article>`).join("");
}
function changeLabel(type){return ({deadline_extended:"Deadline extended",deadline_changed:"Deadline changed",deadline_added:"Deadline added",deadline_removed:"Deadline removed",cancelled:"Notice cancelled",cancellation_status_changed:"Cancellation status changed",status_changed:"Notice status changed",contract_value_changed:"Contract value updated",contract_value_added:"Contract value added",contract_value_removed:"Contract value removed"})[type]||type.replaceAll("_"," ")}
function changeValue(value){return value&&typeof value==="object"?`${value.amount??"Unknown"} ${value.currency??""}`.trim():String(value??"Unknown")}
async function loadChanges(){
 const target=$("#change-events");
 try{
  const r=await fetch("/api/changes?limit=10");if(!r.ok)throw new Error("Change history unavailable");
  const data=await r.json();
  if(!data.changes.length){target.innerHTML='<p class="muted">No notice changes have been detected yet. The feed is checked automatically on schedule.</p>';return}
  target.innerHTML=data.changes.map(x=>`<article class="change-event"><div><b>${esc(changeLabel(x.change_type))}</b><span>${esc(x.source)} · ${esc(x.detected_at.replace("T"," ").slice(0,16))}</span><a href="${esc(x.source_url)}" target="_blank" rel="noopener">${esc(x.title)}</a></div><p>${esc(changeValue(x.old_value))} → ${esc(changeValue(x.new_value))}</p></article>`).join("");
 }catch(e){target.innerHTML=`<p class="muted">${esc(e.message)}</p>`}
}
async function load(force=false){
 $("#search").disabled=true;$("#refresh").disabled=true;$("#status").textContent="Retrieving official notices…";
 try{const p=params();if(force)p.set("refresh","true");const r=await fetch("/api/opportunities?"+p.toString());if(!r.ok)throw new Error((await r.json()).detail||"Unable to retrieve opportunities");render(await r.json());loadChanges()}
 catch(e){$("#status").textContent=e.message;$("#cards").innerHTML=`<div class="empty"><h3>Feed temporarily unavailable</h3><p>${esc(e.message)}</p><p>Try refreshing in a moment.</p></div>`}
 finally{$("#search").disabled=false;$("#refresh").disabled=false}
}
async function refreshProfiles(selectId=""){
 const select=$("#profile-select");
 try{
  const r=await fetch("/api/profiles");if(!r.ok)throw new Error("Could not load saved profiles");
  const data=await r.json();
  select.innerHTML='<option value="">New profile</option>'+data.profiles.map(p=>'<option value="'+esc(p.id)+'">'+esc(p.name)+(p.email_alerts?' · alerts on':'')+'</option>').join("");
  if(selectId)select.value=selectId;
 }catch(e){$("#profile-status").textContent=e.message}
}
function currentProfile(){return {name:$("#profile-name").value.trim(),services:selectedServices().split(",").filter(Boolean),keywords:$("#keywords").value.trim(),location:$("#location").value.trim(),geography:$("#geography").value,buyer_geography:$("#buyer-geography").value,days:Number($("#days").value),email:$("#profile-email").value.trim(),email_alerts:$("#profile-alerts").checked,minimum_score:60,min_value:null,max_value:null}}
async function saveProfile(){
 const status=$("#profile-status"),profile=currentProfile();
 if(!profile.name){status.textContent="Add a profile name first.";return}
 if(profile.email_alerts&&!profile.email){status.textContent="Add an email address to enable alerts.";return}
 const method=loadedProfileId?"PUT":"POST",url=loadedProfileId?"/api/profiles/"+encodeURIComponent(loadedProfileId):"/api/profiles";
 try{const r=await fetch(url,{method,headers:{"Content-Type":"application/json"},body:JSON.stringify(profile)});const data=await r.json();if(!r.ok)throw new Error(data.detail||"Could not save profile");loadedProfileId=data.id;await refreshProfiles(loadedProfileId);status.textContent="Profile saved."}
 catch(e){status.textContent=e.message}
}
async function loadProfile(){
 const id=$("#profile-select").value,status=$("#profile-status");if(!id){status.textContent="Choose a saved profile first.";return}
 try{const r=await fetch("/api/profiles");const data=await r.json();const p=data.profiles.find(x=>x.id===id);if(!r.ok||!p)throw new Error("Profile not found");
  loadedProfileId=p.id;$("#profile-name").value=p.name;$("#profile-email").value=p.email||"";$("#profile-alerts").checked=Boolean(p.email_alerts);
  document.querySelectorAll('input[name="service"]').forEach(x=>x.checked=(p.services||[]).includes(x.value));
  $("#keywords").value=p.keywords||"";$("#location").value=p.location||"";$("#geography").value=p.geography||"any";$("#buyer-geography").value=p.buyer_geography||"any";$("#days").value=String(p.days||30);
  status.textContent="Profile loaded.";load();
 }catch(e){status.textContent=e.message}
}
async function deleteProfile(){
 const id=$("#profile-select").value,status=$("#profile-status");if(!id){status.textContent="Choose a saved profile first.";return}
 try{const r=await fetch("/api/profiles/"+encodeURIComponent(id),{method:"DELETE"});if(!r.ok){const data=await r.json();throw new Error(data.detail||"Could not delete profile")};newProfile();await refreshProfiles();status.textContent="Profile deleted."}
 catch(e){status.textContent=e.message}
}
function newProfile(){loadedProfileId="";$("#profile-select").value="";$("#profile-name").value="";$("#profile-email").value="";$("#profile-alerts").checked=false;$("#profile-status").textContent="New profile. Current filters will be saved."}
$("#profile-save").addEventListener("click",saveProfile);
$("#profile-load").addEventListener("click",loadProfile);
$("#profile-new").addEventListener("click",newProfile);
$("#profile-delete").addEventListener("click",deleteProfile);
$("#profile-select").addEventListener("change",()=>{loadedProfileId="";$("#profile-status").textContent=$("#profile-select").value?"Select Load to apply this profile.":"New profile."});
 function renderAuthMode(){
  const registering=authMode==="register";
  $("#auth-title").textContent=registering?"Create account":"Sign in";
  $("#auth-submit").innerHTML=registering?'Create account <span>→</span>':'Sign in <span>→</span>';
  $("#auth-toggle").textContent=registering?"Back to sign in":"Create the first account / use an invitation";
  $("#invite-field").hidden=!registering;
  $("#auth-password").autocomplete=registering?"new-password":"current-password";
 }
function enterApp(user){
 $("#auth-gate").hidden=true;document.querySelector("main").hidden=false;
 $("#account-email").textContent=user.email;
 refreshProfiles();load();loadChanges();
}
async function initializeAuth(){
 try{const response=await fetch("/api/auth/session");if(response.ok){const data=await response.json();enterApp(data.user);return}}
 catch(e){$("#auth-status").textContent="Tender Radar is temporarily unavailable."}
 $("#auth-gate").hidden=false;document.querySelector("main").hidden=true;renderAuthMode();
}
$("#auth-toggle").addEventListener("click",()=>{authMode=authMode==="login"?"register":"login";$("#auth-status").textContent="";renderAuthMode()});
$("#auth-form").addEventListener("submit",async event=>{
 event.preventDefault();const status=$("#auth-status");status.textContent=authMode==="register"?"Creating account…":"Signing in…";
 const payload={email:$("#auth-email").value.trim(),password:$("#auth-password").value,invite_code:$("#auth-invite").value};
 try{const response=await fetch("/api/auth/"+(authMode==="register"?"register":"login"),{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(payload)});const data=await response.json();if(!response.ok)throw new Error(data.detail||"Authentication failed");$("#auth-password").value="";enterApp(data.user)}
 catch(e){status.textContent=e.message}
});
$("#sign-out").addEventListener("click",async()=>{try{await fetch("/api/auth/logout",{method:"POST"})}finally{document.querySelector("main").hidden=true;$("#auth-gate").hidden=false;$("#auth-password").value="";$("#auth-status").textContent="You have signed out.";authMode="login";renderAuthMode()}});
$("#search").addEventListener("click",()=>load());
$("#refresh").addEventListener("click",()=>load(true));
$("#reset").addEventListener("click",()=>{document.querySelectorAll('input[name="service"]').forEach(x=>x.checked=["cleaning","grounds","building","facilities"].includes(x.value));$("#keywords").value="";$("#location").value="";$("#geography").value="any";$("#buyer-geography").value="any";$("#days").value="30";load()});
initializeAuth();
