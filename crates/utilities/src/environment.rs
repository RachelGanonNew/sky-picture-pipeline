use std::env::{self, VarError};

pub fn env_or_default(name: &str, default: &str) -> Result<String, VarError> {
    match env::var(name) {
        Err(VarError::NotPresent) => Ok(default.to_owned()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_variable_gives_the_default() {
        assert_eq!(
            env_or_default("SKY_PICTURE_VARIABLE_THAT_IS_NOT_SET", "default"),
            Ok("default".to_owned())
        );
    }
}
