library(testthat)

test_that("batchApply", {
  andromeda <- andromeda()
  andromeda$cars <- cars

  doSomething <- function(batch, multiplier) {
    return(nrow(batch) * multiplier)
  }
  result <- batchApply(andromeda$cars, doSomething, multiplier = 2, batchSize = 10)
  result <- unlist(result)

  expect_true(sum(result) == nrow(cars) * 2)
  expect_true(length(result) == ceiling(nrow(cars)/10))
  close(andromeda)
})

test_that("batchApply safe mode", {
  andromeda <- andromeda()
  andromeda$cars <- cars

  doSomething <- function(batch, multiplier) {
    batch$speedSquared <- batch$speed^2
    if (is.null(andromeda$cars2)) {
      andromeda$cars2 <- batch
    } else {
      appendToTable(andromeda$cars2, batch)
    }
  }
  batchApply(andromeda$cars, doSomething, multiplier = 2, batchSize = 10, safe = TRUE)

  cars2 <- andromeda$cars2 %>% collect()
  cars1 <- cars
  cars1$speedSquared <- cars1$speed^2
  expect_equivalent(cars1, cars2)
  close(andromeda)
})

test_that("batchApply progress bar", {
  andromeda <- andromeda()
  andromeda$cars <- cars

  doSomething <- function(batch, multiplier) {
    return(nrow(batch) * multiplier)
  }
  result <- capture_output(batchApply(andromeda$cars, doSomething, multiplier = 2, batchSize = 10, progressBar = TRUE))
  expect_true(stringr::str_count(result, "=") > 100)
  close(andromeda)
})

test_that("groupApply", {
  andromeda <- andromeda()
  andromeda$cars <- cars

  doSomething <- function(batch, multiplier) {
    return(nrow(batch) * multiplier)
  }
  result <- groupApply(andromeda$cars, "speed", doSomething, multiplier = 2, batchSize = 10)
  result <- unlist(result)

  expect_true(sum(result) == nrow(cars) * 2)
  expect_true(length(result) == length(unique(cars$speed)))
  close(andromeda)
})

test_that("groupApply progress bar", {
  andromeda <- andromeda()
  andromeda$cars <- cars

  doSomething <- function(batch, multiplier) {
    return(nrow(batch) * multiplier)
  }
  # debugonce(groupApply)
  result <- capture_output(groupApply(andromeda$cars, "speed", doSomething, multiplier = 2, batchSize = 10, progressBar = TRUE))
  expect_true(stringr::str_count(result, "=") > 100)
  close(andromeda)
})

test_that("groupApply preserves groups ending on batch boundaries", {
  andromeda <- andromeda()
  andromeda$cars <- cars

  result <- groupApply(andromeda$cars, "speed", nrow, batchSize = 2)
  expectedCounts <- as.list(as.integer(table(cars$speed)))
  names(expectedCounts) <- names(table(cars$speed))

  expect_equal(length(result), length(unique(cars$speed)))
  expect_equal(sum(unlist(result)), nrow(cars))
  expect_equal(result, expectedCounts)
  close(andromeda)
})

test_that("groupApply merges unsorted groups and handles mixed-case and NA keys", {
  df <- data.frame(
    grp = c("B", "a", "B", NA, "a", NA, "B"),
    val = seq_len(7),
    stringsAsFactors = FALSE
  )
  andromeda <- andromeda(df = df)

  result <- groupApply(andromeda$df, "grp", function(x) sum(x$val), batchSize = 2)
  expect_equal(length(result), 3)
  expect_equal(result[["B"]], sum(df$val[df$grp == "B" & !is.na(df$grp)]))
  expect_equal(result[["a"]], sum(df$val[df$grp == "a" & !is.na(df$grp)]))
  expect_equal(result[[which(is.na(names(result)))]], sum(df$val[is.na(df$grp)]))
  close(andromeda)
})

test_that("groupApply works with unsorted data and safe mode", {
  df <- data.frame(
    grp = c(2, 1, 2, 1, 2),
    seq = 1:5
  )
  andromeda <- andromeda(df = df)

  result <- groupApply(andromeda$df, "grp", function(x) x$seq, batchSize = 2, safe = TRUE)
  expect_setequal(result[["1"]], c(2, 4))
  expect_setequal(result[["2"]], c(1, 3, 5))

  pbOutput <- capture_output(
    pbResult <- groupApply(andromeda$df, "grp", nrow, batchSize = 2, progressBar = TRUE)
  )
  expect_equal(pbResult, list("1" = 2L, "2" = 3L))
  expect_true(stringr::str_count(pbOutput, "=") > 50)
  close(andromeda)
})

test_that("groupApply forwards groupData and groupValue arguments in ...", {
  andromeda <- andromeda(cars = cars)

  resGroupData <- groupApply(
    andromeda$cars,
    "speed",
    function(x, groupData) nrow(x) + groupData,
    groupData = 10,
    batchSize = 2
  )
  resGroupValue <- groupApply(
    andromeda$cars,
    "speed",
    function(x, groupValue) nrow(x) + groupValue,
    groupValue = 10,
    batchSize = 2
  )

  expected <- as.list(as.integer(table(cars$speed)) + 10)
  names(expected) <- names(table(cars$speed))
  expect_equal(resGroupData, expected)
  expect_equal(resGroupValue, expected)
  close(andromeda)
})

test_that("groupApply keeps NaN and NA distinct across batch boundaries", {
  df <- data.frame(
    grp = c(NaN, NA_real_, 1, NaN, NA_real_, 1),
    val = 1:6
  )
  andromeda <- andromeda(df = df)

  resLarge <- groupApply(andromeda$df, "grp", function(x) x$val, batchSize = 100)
  resSmall <- groupApply(andromeda$df, "grp", function(x) x$val, batchSize = 2)

  expect_equal(length(resSmall), 3)
  expect_equal(names(resSmall), c("1", "NaN", NA_character_))
  expect_setequal(resSmall[["1"]], c(3, 6))
  expect_setequal(resSmall[["NaN"]], c(1, 4))
  expect_setequal(resSmall[[which(is.na(names(resSmall)))]], c(2, 5))
  expect_equal(length(resSmall), length(resLarge))
  close(andromeda)
})

test_that("batchApply and groupApply handle 0-row tables with progressBar = TRUE", {
  andromeda <- andromeda(empty = cars[0, ])

  capture_output(batchRes <- batchApply(andromeda$empty, nrow, progressBar = TRUE))
  capture_output(groupRes <- groupApply(andromeda$empty, "speed", nrow, progressBar = TRUE))

  expect_equal(batchRes, list())
  expect_equal(groupRes, list())
  close(andromeda)
})

test_that("batchTest", {
  andromeda <- andromeda(cars = cars)

  isSpeedNotSorted <- function(batch) {
    return(is.unsorted(batch %>% select("speed") %>% collect()))
  }

  isSpeedSorted <- function(batch) {
    return(!is.unsorted(batch %>% select("speed") %>% collect()))
  }

  expect_true(batchTest(andromeda$cars, isSpeedNotSorted, batchSize = 5) == FALSE)
  expect_true(batchTest(andromeda$cars, isSpeedSorted, batchSize = 100) == TRUE)
})

