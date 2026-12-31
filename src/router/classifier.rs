// Determine the type and estimated complexity of the request.

use crate::router::features::RequestFeatures;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskType {
    General,
    Coding,
    Mathematics,
    Reasoning,
    Summarization,
    StructuredOutput,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Complexity {
    Simple,
    Moderate,
    Complex,
}

#[derive(Debug, Clone)]
pub struct Classification {
    pub task_type: TaskType,
    pub complexity: Complexity,
    pub score: u32,
    pub signals: Vec<&'static str>,
}

pub fn classify(features: &RequestFeatures) -> Classification {
    let mut score = 0u32;
    let mut signals = Vec::new();

    if features.approximate_tokens > 2000 {
        score += 3;
        signals.push("large input");
    } else if features.approximate_tokens > 800 {
        score += 1;
        signals.push("medium input");
    }

    if features.message_count > 8 {
        score += 2;
        signals.push("long conversation");
    } else if features.message_count > 4 {
        score += 1;
        signals.push("conversation context");
    }

    if features.has_code {
        score += 1;
        signals.push("code detected");
    }

    if features.has_math {
        score += 1;
        signals.push("mathematics detected");
    }

    if features.has_multi_part_task {
        score += 2;
        signals.push("multi-part request");
    } else if features.instruction_count >= 2 {
        score += 1;
        signals.push("multiple instructions");
    }

    if features.has_structured_output {
        score += 1;
        signals.push("structured output requested");
    }

    let text = features.last_user_message.to_lowercase();

    let reasoning_terms = [
        "prove",
        "derive",
        "architecture",
        "trade-off",
        "tradeoff",
        "root cause",
        "distributed system",
        "concurrency",
        "optimization",
        "optimisation",
    ];

    let reasoning_hits = reasoning_terms
        .iter()
        .filter(|term| text.contains(*term))
        .count();

    if reasoning_hits >= 2 {
        score += 2;
        signals.push("multiple reasoning indicators");
    } else if reasoning_hits == 1 {
        score += 1;
        signals.push("reasoning indicator");
    }

    let task_type = if features.has_code {
        TaskType::Coding
    } else if features.has_math {
        TaskType::Mathematics
    } else if features.has_structured_output {
        TaskType::StructuredOutput
    } else if reasoning_hits > 0 || features.has_multi_part_task {
        TaskType::Reasoning
    } else if features.approximate_tokens > 800 {
        TaskType::Summarization
    } else {
        TaskType::General
    };

    let complexity = match score {
        0..=3 => Complexity::Simple,
        4..=6 => Complexity::Moderate,
        _ => Complexity::Complex,
    };

    Classification {
        task_type,
        complexity,
        score,
        signals,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::router::features::RequestFeatures;

    #[test]
    fn simple_request_is_simple() {
        let features = RequestFeatures {
            last_user_message: "Hello".to_string(),
            ..Default::default()
        };

        let result = classify(&features);

        assert_eq!(result.complexity, Complexity::Simple);
        assert_eq!(result.score, 0);
    }

    #[test]
    fn complex_request_has_multiple_signals() {
        let features = RequestFeatures {
            approximate_tokens: 3000,
            has_code: true,
            has_multi_part_task: true,
            last_user_message: "Analyze the architecture and root cause".to_string(),
            ..Default::default()
        };

        let result = classify(&features);

        assert_eq!(result.complexity, Complexity::Complex);
    }

    #[test]
    fn code_alone_does_not_mean_complex() {
        let features = RequestFeatures {
            has_code: true,
            last_user_message: "Write a simple function".to_string(),
            ..Default::default()
        };

        let result = classify(&features);

        assert_eq!(result.complexity, Complexity::Simple);
    }
}
