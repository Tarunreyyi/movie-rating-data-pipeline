from db_connection import engine


def create_tables():
    try:
        with open("sql/create_tables.sql", "r") as file:
            sql_script = file.read()

        with engine.begin() as connection:
            connection.exec_driver_sql(sql_script)

        print("Database tables created successfully!")

    except Exception as error:
        print("Error creating tables:", error)


if __name__ == "__main__":
    create_tables()
