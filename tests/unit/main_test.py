from alchemy import main


def test_find_all_taxis():
    taxis = main.find_all_taxis()
    assert taxis.count() > 5


def test_find_abc_users(spark, users_df):
    users = main.find_abc_users(spark, users_df)
    assert users.count() == 3
