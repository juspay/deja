//! `#[deja::auto]` wraps every shape of function the host may mark, and with no hook
//! installed each one behaves as the plain function.
#![allow(clippy::unwrap_used, clippy::panic)]

use std::{future::Future, pin::Pin};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;

struct TestHost;

impl deja::auto::Host for TestHost {
    fn capture<T: Serialize>(value: &T) -> Value {
        serde_json::to_value(value).unwrap_or(Value::Null)
    }

    fn rebuild<T: DeserializeOwned>(recorded: Value) -> Option<T> {
        serde_json::from_value(recorded).ok()
    }

    fn conceal_input<T: Serialize>(args: &mut Value, _result: Option<&T>) {
        *args = Value::Null;
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Card {
    number: String,
}

/// Not serializable: recorded as its type, and a result of it is never rebuilt.
struct Opaque(u8);

#[deja::auto(host = TestHost)]
fn last_four(card: &Card) -> String {
    card.number
        .chars()
        .rev()
        .take(4)
        .collect::<String>()
        .chars()
        .rev()
        .collect()
}

#[deja::auto(host = TestHost, makes)]
fn parse(number: &str) -> Result<Card, std::num::ParseIntError> {
    number.parse::<u64>()?;
    Ok(Card {
        number: number.to_owned(),
    })
}

#[deja::auto(host = TestHost)]
async fn doubled(value: u32, _opaque: Opaque) -> u32 {
    value * 2
}

#[deja::auto(host = TestHost)]
fn opaque_result(value: u8) -> Opaque {
    Opaque(value)
}

#[deja::auto(host = TestHost)]
fn generic<T: Clone>(value: &T) -> T {
    value.clone()
}

impl Card {
    #[deja::auto(host = TestHost, site = "Card::number")]
    fn number(&self) -> &str {
        &self.number
    }

    #[deja::auto(host = TestHost, site = "Card::into_number")]
    fn into_number(self) -> String {
        self.number
    }

    #[deja::auto(host = TestHost, site = "Card::set")]
    fn set(&mut self, number: String) {
        self.number = number;
    }

    #[deja::auto(host = TestHost, site = "Card::append")]
    async fn append(&mut self, suffix: &mut String) -> usize {
        self.number.push_str(suffix);
        suffix.clear();
        self.number.len()
    }

    /// The shape `#[async_trait]` gives a method.
    #[deja::auto(host = TestHost, site = "Card::boxed")]
    fn boxed<'a>(&'a self, suffix: &'a str) -> Pin<Box<dyn Future<Output = String> + Send + 'a>> {
        Box::pin(async move { format!("{}{suffix}", self.number) })
    }
}

/// Polls a future that never waits.
fn now<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut context) {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the future waited"),
    }
}

#[test]
fn every_shape_runs_as_plain_code_with_no_hook() {
    let mut card = Card {
        number: "4000056655665556".into(),
    };
    assert_eq!(last_four(&card), "5556");
    assert_eq!(
        parse("42").unwrap(),
        Card {
            number: "42".into()
        }
    );
    assert!(parse("x").is_err());
    assert_eq!(now(doubled(21, Opaque(0))), 42);
    assert_eq!(opaque_result(7).0, 7);
    assert_eq!(generic(&3_u8), 3);
    assert_eq!(card.number(), "4000056655665556");
    assert_eq!(now(card.boxed("!")), "4000056655665556!");
    card.set("1".into());
    let mut suffix = String::from("23");
    assert_eq!(now(card.append(&mut suffix)), 3);
    assert!(suffix.is_empty());
    assert_eq!(card.into_number(), "123");
}
