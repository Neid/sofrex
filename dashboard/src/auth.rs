use askama::Template;
use axum::{
    Form,
    extract::Query,
    middleware::Next,
    response::{Html, IntoResponse, Redirect, Response},
};
use axum_extra::extract::{
    SignedCookieJar,
    cookie::{Cookie, SameSite},
};
use serde::Deserialize;
use std::collections::HashMap;
use time::Duration;

pub const SESSION_COOKIE: &str = "sofrex_session";
const SESSION_TOKEN: &str = "authenticated";

/// Dashboard login credentials, read from the environment so none are baked into
/// the binary. Defaults are provided only for a local demo run.
fn username() -> String {
    std::env::var("DASHBOARD_USER").unwrap_or_else(|_| "admin".to_string())
}
fn password() -> String {
    std::env::var("DASHBOARD_PASSWORD").unwrap_or_else(|_| "changeme".to_string())
}

#[derive(Template)]
#[template(path = "login.html")]
pub struct LoginTemplate {
    pub error: bool,
}

#[derive(Deserialize)]
pub struct LoginForm {
    pub username: String,
    pub password: String,
}

pub async fn get_login(Query(params): Query<HashMap<String, String>>) -> Html<String> {
    Html(LoginTemplate { error: params.contains_key("error") }.render().unwrap())
}

pub async fn post_login(
    jar: SignedCookieJar,
    Form(form): Form<LoginForm>,
) -> impl IntoResponse {
    if form.username == username() && form.password == password() {
        let cookie = Cookie::build((SESSION_COOKIE, SESSION_TOKEN))
            .max_age(Duration::days(10))
            .same_site(SameSite::Strict)
            .http_only(true)
            .path("/")
            .build();
        (jar.add(cookie), Redirect::to("/")).into_response()
    } else {
        Redirect::to("/login?error=1").into_response()
    }
}

pub async fn logout(jar: SignedCookieJar) -> impl IntoResponse {
    let jar = jar.remove(Cookie::build(SESSION_COOKIE).path("/").build());
    (jar, Redirect::to("/login")).into_response()
}

pub async fn auth_middleware(jar: SignedCookieJar, request: axum::extract::Request, next: Next) -> Response {
    if jar.get(SESSION_COOKIE).is_some_and(|c| c.value() == SESSION_TOKEN) {
        next.run(request).await
    } else {
        Redirect::to("/login").into_response()
    }
}
