import akka.actor.typed.{ActorSystem, Behavior, ActorRef}
import akka.actor.typed.scaladsl.Behaviors


// Main application
object EventSourcingMain {
  def apply(): Behavior[EBayMessage] = Behaviors.setup { context =>
    
    val ebayActor = context.spawn(EBayEventSourcing(), "ebay")
    val bank = context.spawn(Bank(), "bank")
    val seller = Seller.spawn(context, "john-seller", 1000, bank)
    val seller2 = Seller.spawn(context, "jane-seller", 1001, bank)
    val seller3 = Seller.spawn(context, "joe-seller", 1004, bank)
    val seller4 = Seller.spawn(context, "jill-seller", 1005, bank)
    val seller5 = Seller.spawn(context, "jim-seller", 1006, bank)
    val bidder = Bidder.spawn(context, "alice-bidder", 1002, bank)
    val bidder2 = Bidder.spawn(context, "bob-bidder", 1003, bank)
    val bidder3 = Bidder.spawn(context, "carol-bidder", 1007, bank)
    val bidder4 = Bidder.spawn(context, "dave-bidder", 1008, bank)
    val bidder5 = Bidder.spawn(context, "eve-bidder", 1009, bank)
    val bidder6 = Bidder.spawn(context, "frank-bidder", 1010, bank)
    val bidder7 = Bidder.spawn(context, "grace-bidder", 1011, bank)
    val bidder8 = Bidder.spawn(context, "hank-bidder", 1012, bank)
    val bidder9 = Bidder.spawn(context, "irene-bidder", 1013, bank)
    val bidder10 = Bidder.spawn(context, "jill-bidder", 1014, bank)

    seller ! CreateAuctionRequest("Car", 100, ebayActor)
    seller ! CreateAuctionRequest("House", 500, ebayActor)
    seller2 ! CreateAuctionRequest("Phone", 200, ebayActor)
    seller2 ! CreateAuctionRequest("Bike", 30, ebayActor)
    seller3 ! CreateAuctionRequest("Laptop", 300, ebayActor)
    seller3 ! CreateAuctionRequest("Tablet", 150, ebayActor)
    seller4 ! CreateAuctionRequest("Chair", 50, ebayActor)
    seller4 ! CreateAuctionRequest("Desk", 70, ebayActor)
    seller5 ! CreateAuctionRequest("TV", 400, ebayActor)
    seller5 ! CreateAuctionRequest("Monitor", 100, ebayActor)
    Thread.sleep(300)
    // Place bids
    bidder ! GetAuctionsRequest(bidder, ebayActor)
    bidder2 ! GetAuctionsRequest(bidder2, ebayActor)
    Thread.sleep(300)
    bidder ! PlaceBidRequest(200, ebayActor)
    Thread.sleep(300)
    bidder2 ! PlaceBidRequest(300, ebayActor)
    Thread.sleep(300)


    context.self ! TerminateSystem

    Behaviors.receiveMessage {
      case TerminateSystem =>
        context.log.info("Shutting down the system.")
        Behaviors.stopped
      case _ => Behaviors.same
    }
  }
}


object Main {
  def main(args: Array[String]): Unit = {
    val system = ActorSystem(EventSourcingMain(), "ebay-system")
    system.whenTerminated
  }
}

