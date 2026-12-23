Cricket Auction Simulator

Project Overview

Cricket Auction Simulator is a multiplayer web application that allows friends to participate in cricket player auctions, build their own teams, manage squads, and trade players.

The platform supports four different auction categories:

- IPL Auction – Build teams using players from the IPL player pool.
- IPL Legends Auction – Create teams featuring legendary IPL players.
- ODI Auction – Build squads using players suited to One Day International cricket.
- Test Auction – Build squads using players suited to Test cricket.

Each category provides a separate cricket auction experience.

Key Features

1. Multiplayer Auction

- Supports 10 teams.
- Each team starts with a purse of ₹120 Crore.
- Multiple users can participate in bidding.
- Players are automatically selected randomly within predefined auction sets.
- The auction follows the predefined set sequence.
- Each player appears only once during the auction, except during the unsold round.
- The host can pause, resume, and stop the auction.
- The host can configure the maximum bidding limit as ₹25 Crore or ₹30 Crore.
- The highest valid bidder wins the player.

2. Squad Management

- Minimum squad size: 18 players.
- Maximum squad size: 25 players.
- Maximum overseas players: 8.
- Displays player names, roles, nationality, and purchase prices.
- Tracks each team's remaining purse.
- Automatically updates squad details after successful purchases and trades.

3. Trade Centre

- A separate Trade Centre is available after the auction.
- The host can configure the trading window for 5, 10, 15, 20, or 25 minutes.
- Teams can propose player exchanges with other teams.
- Supports flexible exchanges, including 1-for-1, 1-for-2, 2-for-1, and other combinations.
- Only player exchanges are allowed; no direct cash transfers.
- Receiving teams can inspect trade proposals and accept or reject them.
- Rejected proposals can include an optional reason.
- Accepted trades automatically update both teams' squads and financial values.
- Trade history is maintained.

4. Trade Validation

- Validates squad size before accepting a trade.
- Ensures overseas player limits are not exceeded.
- Checks financial calculations and remaining purse.
- Invalid proposals are rejected before reaching the receiving team.
- Exceptional financial trades can be referred to the host for approval.
- Successful exchanges update both squads together to prevent incomplete transactions.

5. Host Controls

- Configure auction settings and maximum bid limits.
- Control auction pause, resume, and stop options.
- Monitor team squads and remaining purses.
- Start and close the trading window.
- Configure trade duration.
- Monitor trade proposals and history.
- Review exceptional trades requiring approval.

6. Sound Effects

- Short sound effects for bids.
- Separate sounds for sold, unsold, and auction completion.
- Mute and volume controls.

Technologies Used

Technology| Purpose
HTML| Frontend structure
CSS| Styling and layout
JavaScript| Frontend functionality
Python Flask| Backend development
Neon PostgreSQL| Database
Git & GitHub| Version control and collaboration

Prerequisites

- Python installed.
- Git installed.
- A Neon PostgreSQL database.
- A code editor such as Visual Studio Code.

Installation and Setup

1. Clone the Repository

git clone <repository-url>

Navigate into the cloned project:

cd <repository-folder>

2. Set Up Python Environment

python -m venv venv

Windows:

venv\Scripts\activate

Linux / macOS:

source venv/bin/activate

3. Install Dependencies

pip install -r requirements.txt

4. Configure the Database

- Create a PostgreSQL database using Neon.
- Obtain the database connection string from Neon.
- Configure the connection string according to the application's database settings.
- Ensure the required database tables are initialized.

5. Run the Application

Start the Flask application using the project's configured Flask entry point.

flask --app <flask-entry-file> run

Open the local address displayed in the terminal in your browser.

Project Goal

The goal is to create a multiplayer cricket auction platform that brings together IPL, IPL Legends, ODI, and Test player auctions, allowing users to experience team building, competitive bidding, squad management, and player trading.
Website Link
[(https://pavilion-cricket-auction.onrender.com/)](https://pavilion-cricket-auction.onrender.com/)
